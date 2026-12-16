# connectnats 开发清单

| 项目 | 内容 |
|---|---|
| 状态 | v1.0.0 已发布（唯一 v1 线协议；语义基准为 connect） |
| 目标版本 | `v1.0.0`（已发布；`v0.1.0` 的 tag 已删除，从未发布；0.x 线协议与 1.0.0 不互通） |
| 依据 | [design.md](design.md)、[protocol.md](protocol.md)、[decisions.md](decisions.md) |
| 用法 | 每个任务都有唯一 ID 与验收标准；PR 标题引用任务 ID（如 `M3-T2: client unary send/receive`） |

---

## 1. 交付目标

`v1.0.0` 发布时，下面这些必须同时成立：

1. `connectnats.NewTransport` + `connectnats.Mount` 可用，且不修改 connect-go 核心。
2. 一元、服务端流、客户端流、双向流全部通过集成测试（进程内 nats-server）。
3. 流语义与 `connecthttp` / `connectinprocess` 对齐：`io.EOF` 粘性、一元基数校验、header/trailer、错误 scrub、取消与 deadline。
4. 多实例 queue group 负载均衡 + 单流粘性有测试覆盖。
5. 窗口、保活、`DataLoss` 检测在故障注入测试中生效。
6. `go vet`、`golangci-lint`、`go test -race`、`goleak` 全绿；核心 wire 包覆盖率 ≥ 85%。
7. 文档：README、design、protocol、development-plan、decisions 与最终 API 一致（`go doc` 示例可编译）。

明确不做（见 design.md §1.3）：JetStream、chunk、at-least-once、NATS micro 的服务注册与端点模型。1.0 只提供默认关闭的 `$SRV` 发现与统计适配器（`WithMicroDiscovery`），它不是 `micro.AddService` 的替代品，也不接管鉴权。`v1.0.0` 冻结线协议 v1，不兼容的改动留到 v2.x。

---

## 2. 工程约定

| 项 | 约定 |
|---|---|
| Go 版本 | 根与 `example/` 为 `go 1.27.0`、`tools/` 为 `go 1.26.0`，三者均为 `toolchain go1.27.5`（`go` 指令按 n-1 规范取当前最新稳定次版本的前一个次版本，不写补丁号；依赖要求更高时取较高值：`nats-server/v2 v2.15.4` 等要求 `go 1.27.0`。开发/CI 用 `toolchain` 固定到修复 GO-2026-7037/7038/7039/7049/7051/7052 的 1.27.5，见 README、`docs/dev-environment.md` 与 ADR-087） |
| 模块路径 | `github.com/chenjpu/connectnats` |
| 依赖 | `connectrpc.com/connect/v2`、`github.com/nats-io/nats.go`；测试加 `github.com/nats-io/nats-server/v2`、`go.uber.org/goleak` |
| 本地开发 | `go.mod` 里 `replace connectrpc.com/connect/v2 => ../connect-go`；发布前移除 |
| 包布局 | 单包 `connectnats`，测试辅助放 `internal/natstest` |
| 文件头 | 所有 `.go` 文件带 Apache 2.0 头（与 connect-go 一致） |
| 错误 | 返回 `*connect.Error`，禁止裸 `errors.New` 穿透到调用方；内部错误用 `fmt.Errorf("...: %w")` 包装后再映射 |
| 日志 | 库内不打印日志；可选 `WithLogger(*slog.Logger)`，仅记录协议异常与 panic 堆栈 |
| goroutine | 每个流最多 1 个 reader + 1 个 handler goroutine；所有 goroutine 必须能被 `Close`/`Shutdown` 终止；测试用 `goleak.VerifyTestMain` |
| 并发 | 每个流一把 `sync.Mutex` + `sync.Cond`（或 channel 通知）；不要用 `time.Sleep` 轮询 |
| 命名 | 与 `connecthttp` 对齐：`NewTransport`、`Mount`、`Service`、`Option`、`WithXxx` |
| 协议词汇 | 只使用 connect 已定义的名称（`Connect-Protocol-Version`、`Connect-Content-Encoding`、`Connect-Accept-Encoding`、`Connect-Timeout-Ms`、end-stream message）；新增词汇必须能说清「NATS 缺什么」，并写进 design.md |
| 注释 | 导出的标识符必须有 doc comment，说明流语义与阻塞条件 |
| 提交粒度 | 一个 PR 一个任务或一组强相关任务；diff 目标 ≤ 600 行 |

---

## 3. 里程碑总览

| ID | 名称 | 目标 | 退出条件 |
|---|---|---|---|
| M0 | 工程基线 | 模块、依赖、CI、测试辅助 | `go build ./...` + `go test ./...` 在 CI 通过 |
| M1 | Wire 层 | 帧编解码、subject 映射、end-stream message、压缩协商、序号/窗口纯逻辑 | 单元测试覆盖 §14 全部检查项 |
| M2 | 服务端骨架 + 一元 | `Mount`、dispatch、`ServerStream`（unary）、panic 兜底 | 用裸 NATS 发布驱动的 unary 测试通过 |
| M3 | 客户端 + 一元端到端 | `NewTransport`、`ClientStream`（unary）、后台 reader | unary 端到端测试通过（含错误、header、trailer） |
| M4 | 服务端流 + 客户端流 | 多消息收发、`close-send`、基数校验 | 两种流型的集成测试通过（窗口先关闭） |
| M5 | 双向流 | 请求方向结束、并发收发、终止顺序 | `PingService.CumSum` 全场景测试通过 |
| M6 | 流控 / 保活 / 故障 | credit 窗口、ping、`DataLoss`、重连、慢消费者 | 故障注入测试全绿；无静默丢消息 |
| M7 | 运维与安全 | `Shutdown`、并发上限、size 限制、subject 校验、可观测性 | 安全用例 + 优雅退出用例通过 |
| M8 | 契约对齐与发布 | 契约测试、基准、文档、`v0.1.0` | 发布清单全部勾选 |

依赖关系：M1 → M2 → M3 → M4 → M5；M6 依赖 M4/M5；M7 可与 M6 并行；M8 最后。

---

## 4. M0 工程基线

| ID | 任务 | 产出 | 验收 |
|---|---|---|---|
| M0-T1 | 初始化模块与依赖 | `go.mod`、`go.sum` | `go mod tidy` 无差异；`replace` 指向 `../connect-go` |
| M0-T2 | 目录与占位文件 | `connectnats.go`（`NewTransport` 返回 `not implemented` 的临时实现可先不加）、`internal/natstest/natstest.go` | `go build ./...` 通过 |
| M0-T3 | 测试辅助：进程内 NATS | `internal/natstest` 提供 `RunServer(t)` 返回 `*nats.Conn` + `*server.Server`，随机端口，`t.Cleanup` 关闭 | 冒烟测试：连接、pub/sub、header 往返 |
| M0-T4 | 测试辅助：辅助断言 | `internal/natstest/assert.go`：`RequireCode(t, err, connect.CodeXxx)`、`RequireEOF` | 被后续测试复用 |
| M0-T5 | goreleaser / 许可证 / README 校验 | `.goreleaser.yaml`（可选）、`LICENSE` | `LICENSE` 与 connect-go 一致 |
| M0-T6 | golangci-lint 配置 | `.golangci.yml` 与 connect-go 对齐（errcheck、govet、staticcheck、revive） | 本地 `golangci-lint run` 通过 |
| M0-T7 | CI 工作流 | `.github/workflows/ci.yml`：`build`、`test -race`、`lint`、`vet` | PR 上全绿 |
| M0-T8 | `goleak` 接入 | `TestMain` 校验无 goroutine 泄漏 | 骨架测试通过 |

---

## 5. M1 Wire 层（无 NATS 依赖，纯函数）

> 这一层可以完全不依赖 `nats.Conn`，输入输出用 `map[string][]string` + `[]byte`，便于表驱动测试与 fuzz。

| ID | 任务 | 产出 | 验收 |
|---|---|---|---|
| M1-T1 | 帧常量与类型 | `wire.go`：`frameOpen`…`framePing`、`parseFrame`、`writeFrame` | 未知帧名返回 `Internal`；缺 `Connect-Frame` 返回 `Internal` |
| M1-T2 | header 读写原语 | `header.go`：`setInt`/`getInt`/`setBool`/`getBool`/`setList`/`getList`，canonicalize | 拒绝负数、溢出、前导零、`0/1` 之外的 bool；表驱动测试 |
| M1-T3 | 用户元数据映射 | `metadata.go`：`Connect-Req/Res-<Key>` ↔ `connect.Header`；方向校验 | 多值保序；`-Bin` 往返；CR/LF 拒绝；非法 key 丢弃；`reqInbox` 上出现 `Connect-Res-*`（或反之）→ `Internal` |
| M1-T4 | canonicalize 冲突检测 | 同上 | 两个 key canonicalize 后相同 → `Internal` |
| M1-T5 | subject 映射 | `subject.go`：`SubjectForProcedure`、`ServiceSubject`、`ValidateInbox` | 表驱动：合法/非法 procedure、通配符、空白、token 数、后缀 |
| M1-T6 | 终止载荷编解码 | `status.go`：`encodeEndStream(*connect.Error, *connect.Header) ([]byte, error)`、`decodeEndStream([]byte) (*connect.Error, connect.Header, error)` | 形状为 `{"error":…,"metadata":…}`；成功省略 payload；未知 code → `Unknown` 且保留 message/details；`value` base64 / `debug` JSON 往返；metadata 多值与 `-Bin` 往返；超限两步降级 |
| M1-T7 | 序号/窗口计算 | `flow.go`：`windowState`（sent/consumed/recvTotal/lastCredited） | 纯逻辑单测：`sent-consumed<=w`、credit 触发阈值、`max` 合并幂等 |
| M1-T8 | 帧头校验组合 | `wire.go`：`validateOpenHeaders` 按 protocol.md §11 的 13 步顺序 | 每种失败码各一条用例；service 不匹配 → 静默丢弃标记 |
| M1-T9 | Fuzz | `wire_fuzz_test.go`：`FuzzParseFrame`、`FuzzDecodeEndStream` | 30s fuzz 无 panic、无 OOM（header 长度受限） |
| M1-T10 | 压缩协商原语 | `compression.go`：解析 `Connect-Content-Encoding`/`Connect-Accept-Encoding`，选择响应编码，校验 `Connect-Compressed` 一致性 | 编码为 `identity` 却带 `Connect-Compressed: 1` → `Internal`；不可满足的 Accept 列表 → `Unimplemented` |
| M1-T11 | Benchmark 基线 | `wire_bench_test.go` | `go test -bench` 记录基线，作为 M8 回归对比 |

**M1 完成标志**：protocol.md §14 的清单每一条都有对应测试用例。

---

## 6. M2 服务端骨架 + 一元

| ID | 任务 | 产出 | 验收 |
|---|---|---|---|
| M2-T1 | `Option` 与共享配置 | `connectnats.go`：`options` 结构、`WithSubjectPrefix`、`WithInboxPrefix`、`WithQueueGroup`、`WithWindow`、`WithMaxConcurrentCalls` | 默认值有单测；非法值（空前缀、含通配符）在 `Mount`/`NewTransport` 返回错误 |
| M2-T2 | `Mount` 与服务路由表 | `server.go`：遍历 `server.Specs()`，按 service 分组，`QueueSubscribe(serviceSubject, queueGroup, cb)` | 两个服务 → 两个订阅；同一服务多方法 → 一个订阅；订阅失败整体回滚 |
| M2-T3 | `Service` 生命周期 | `server.go`：`Service`、活跃流注册表、`Shutdown(ctx)` 骨架（先只退订） | 退订后新 `open` 得到 503 → 客户端 `Unavailable`（M3 验证） |
| M2-T4 | `open` 解析与派发 | `server_dispatch.go`：按 protocol.md §11 校验；构造 `*connect.CallInfo`（`Spec`/`Protocol`/`Codec`/编码/`TransportInfo`）并调 `server.Call(ctx, procedure, info, stream)` | 每种失败码用例；未知 procedure 命中 `SetUnknownHandler`；service 不匹配 → 静默丢弃（无 `end`、不占并发名额）；`info.Spec.Procedure == procedure`；`ready` 之前的失败只发一条 `end`（提前终止），且不建 `reqInbox` 订阅 |
| M2-T5 | 并发信号量 | `server_dispatch.go` | 超限时立即发 `end` + `ResourceExhausted`，且不建订阅 |
| M2-T6 | `reqInbox` 订阅 | `server_stream.go`：`ChanSubscribe`，容量 `window+controlSlack` | 订阅先于 `ready`；订阅失败 → `end`+`Unavailable` |
| M2-T7 | `serverStream` 骨架（unary） | `server_stream.go`：`Receive`（预取消息 + 基数校验）、`SendHeaders`、`Send`、`finalize`；reader 侧 `singleRequest` 标志（未注册方法用客户端声明的流类型） | 0 条/2 条请求 → `Unimplemented`；`Send` 自动 flush header；handler 从不调用 `Receive` 时 cardinality 判定仍生效 |
| M2-T8 | panic 与 scrub | `server_stream.go` + `errors.go`：`recover`、`scrubHandlerError` 复刻（ADR-010） | panic → 客户端 `Internal`，message 为固定文案（不含 panic 值），原始值只进本地日志 |
| M2-T9 | 测试驱动：裸 NATS 发布 open | `server_test.go`：手写 open 帧 + 手动订阅 respInbox 断言 | 服务端可独立于客户端实现被测试 |

> 注：connect 的 `scrubHandlerError` 对普通 error 返回 `Unknown` 且 **空 message**；对 panic 建议映射为 `Internal` 且 message 固定为 `"panic in server"`（不带原始 panic 值），原始值只进本地日志。这样既不泄露内部信息，也便于排障。

---

## 7. M3 客户端 + 一元端到端

| ID | 任务 | 产出 | 验收 |
|---|---|---|---|
| M3-T1 | `NewTransport` + `Transport` | `transport.go`：持有 `*nats.Conn` 与 `options`，`NewTransport(conn, options...) (*Transport, error)`（keepalive 循环留到 M6，因此暂不提供 `Close`） | `var _ connect.Transport = (*Transport)(nil)`；`conn == nil` 与非法选项返回错误 |
| M3-T2 | `NewClientStream` 骨架 | `client_stream.go`：生成两个 inbox、`ChanSubscribe(respInbox)`、用 `connect.CallInfoForClientContext(ctx)` 取 `CallInfo` 并填 `Protocol="nats"`、`Spec`、编码与 `TransportInfo` | 订阅先于 open；订阅失败返回 `*connect.Error{Unavailable}`；ctx 无 `CallInfo` 时不 panic |
| M3-T3 | open 发布 | `client_stream.go`：`publishOpen(hasMessage)`，用 `PublishMsg` + `Reply=respInbox`（**不用** `nats.Request*`，它只等一条响应） | 无订阅者时由 503 状态消息（§3.1）映射为 `Unavailable`，不依赖 `Request` 的返回值 |
| M3-T4 | 后台 reader | `client_stream.go`：`ready`/`headers`/`msg`/`credit`/`ping`/`end` 分发 | 未知帧 → `Internal`；序号缺口 → `DataLoss`；`end` 记录终止态 |
| M3-T5 | `Receive`（unary 基数校验） | `client_stream.go` | 0 条 → `Unimplemented("unary stream has zero messages")`；2 条 → `multiple messages`；`end` 后返回 `io.EOF`；**首次 `Receive` 也会触发 `open`**（connect 契约） |
| M3-T6 | `SendHeaders` / `Send` / `CloseSend` 幂等 | `client_stream.go` | 重复调用返回 nil；`Send` 在 `end` 后返回 `io.EOF`；header 在 open 发布后被冻结 |
| M3-T7 | `Close` 与资源释放 | `client_stream.go` | 幂等；可并发于 `Receive`；退订 `respInbox`；连接关闭时由订阅的 closed handler 唤醒 reader；`goleak` 通过 |
| M3-T8 | 503 / no-responders 与状态消息 | `client_stream.go` | 无服务实例时收到 `Status: 503` 状态消息（无 `Connect-Frame`）→ `Unavailable`，不得判 `Internal`；其他 `Status` → `Unavailable`；测试用未挂载的 subject 触发 |
| M3-T9 | unary 端到端测试 | `client_test.go` | 成功、错误带 details、header 往返、trailer 往返、0/2 条响应、deadline、取消 |
| M3-T10 | `ClientInfo` 与 `TransportInfo` | `observability.go` | `ClientInfoForContext` 可用；字段在 `Receive` 后可见 |
| M3-T11 | `ready` 之前的出站排队 | `client_stream.go`：`outbox` 队列 + `flushOutbox` | `CallUnary` 路径下 `close-send` 一定在 `ready` 之后发布（用服务端订阅时序断言）；`credit`/`ping` 同样排队 |
| M3-T12 | `opening` 阶段取消（protocol.md §10.5） | `client_stream.go` | 宽限期内收到 `ready` 则发 `cancel`；超期则退订并返回 `Canceled`；服务端 handler 不会悬挂 |
| M3-T13 | 提前终止（`end` 先于 `ready`） | `client_stream.go` | 版本不符 / codec 不支持 / 并发超限时 `Receive` 直接返回对应错误；reader 不要求先见到 `ready`；`ready` 之后的帧被丢弃 |

---

## 8. M4 服务端流 + 客户端流

| ID | 任务 | 产出 | 验收 |
|---|---|---|---|
| M4-T1 | 服务端多消息 `Send` | `server_stream.go` | 连续 N 条；`Send` 后 `CallInfo.SendStats` 正确 |
| M4-T2 | 服务端 `SendHeaders` 语义 | `server_stream.go` | 只发一次；`Send` 自动 flush；`headers` 帧可单独发送 |
| M4-T3 | 客户端 `Receive` 循环 | `client_stream.go` | N 条后 `io.EOF`；`ReceiveStats` 正确 |
| M4-T4 | 客户端流的 `close-send` | `client_stream.go` + `server_stream.go` | 服务端 `Receive` 在 `close-send` 后返回 `io.EOF`（粘性） |
| M4-T5 | 服务端 `Receive` 循环与预取 | `server_stream.go` | 预取消息只返回一次；reader 在 single-request RPC（注册表 `unary`/`server`，或未知方法由客户端声明）收到第 1 条即标记 rxEOF，不等 `close-send`；随后的 `close-send` 被忽略，再来的 `msg` 按 connect 的基数校验判 `Unimplemented` |
| M4-T6 | 服务端流提前错误 | `server_stream.go` | 发 N 条后返回 `NotFound`：客户端先收 N 条再收错误 |
| M4-T7 | 客户端流提前结束 | `client_stream.go` | 服务端返回错误后，客户端 `Send` → `io.EOF`，`Receive` → 该错误 |
| M4-T8 | 客户端流的响应基数校验 | `client_stream.go` | 0 条响应 → `Unimplemented`；2 条 → `Unimplemented` |
| M4-T9 | trailer 往返 | 两侧 `end` 编解码 | `ResponseTrailer` 多值、`-Bin`、空值在 `Receive` 返回 `io.EOF` 之前可见；header 里不再出现 `Connect-Trailer-*` |
| M4-T10 | 集成测试 | `stream_test.go` | 服务端流 N=1/1000；客户端流 N=1/1000；中途错误；中途取消 |

> 本阶段以 `WithWindow(0)`（不限）为主，channel 容量由 `WithReadBuffer` 固定（默认 1024）；`window == 0` 时不发 credit（protocol.md §8.3）。有限的窗口路径已在 M3/M4 的 `WithWindow(2)` 小规模用例中跑通，M6 再补逐条放行、半窗口 credit 与 `DataLoss` 的完整验证。

---

## 9. M5 双向流

| ID | 任务 | 产出 | 验收 |
|---|---|---|---|
| M5-T1 | 客户端 `Send` 与 `Receive` 并发 | `client_stream.go` | 两个 goroutine 并发 10k 轮无死锁、无数据竞争（`-race`） |
| M5-T2 | `CloseSend` 后继续接收 | `client_stream.go` | `CloseSend` 后仍处理 `msg`/`credit`/`end`（`ping` 属 M6） |
| M5-T3 | 服务端 `Receive` EOF 后继续 `Send` | `server_stream.go` | `rx-closed` 状态 `Send` 仍可用 |
| M5-T4 | `close-send` 后收到 `msg` | `server_stream.go` | 判 `Internal` 并 `finalize` 一次 |
| M5-T5 | 终止顺序不变式 | `client_stream.go`、`server_stream.go` | 优雅终止先耗尽 pending；中止丢弃 pending（两条用例各一） |
| M5-T6 | `finalize` 单次 | `server_stream.go` | reader 与 handler 竞争下 `end` 只发 1 条（用计数器断言） |
| M5-T7 | `PingService.CumSum` 测试夹具 | `bidi_test.go` | 复用 `connect-go/internal/gen/...pingv1connect`；交错 echo 10k 次 |

> M5-T7 的原始设想不可行：core 的 ping 生成代码在 `connectrpc.com/connect/v2/internal/gen` 下，Go 的 internal 规则禁止 `connectnats` 模块导入。`bidi_test.go` 改为手写同语义的 CumSum handler（`wrapperspb.Int32Value` 累加回显），测的仍是传输层。
| M5-T8 | 服务端先发 / 客户端先发 | `bidi_test.go` | 两种顺序都能工作（`SendHeaders` 后直接 `Receive`） |
| M5-T9 | 0/0 流 | `bidi_test.go` | 立即 `CloseSend` → 服务端 EOF → 客户端 EOF |
| M5-T10 | 死锁文档与 `WithSendStallTimeout` 骨架 | `connectnats.go`（选项）、doc comment | 选项存在且默认 0；测试验证 ctx 超时路径。**后续已接线**：两侧 `Send` 等待 credit 超过 d 返回 `ResourceExhausted`（`stall.go`、`stall_test.go`） |

---

## 10. M6 流控 / 保活 / 故障语义

| ID | 任务 | 产出 | 验收 |
|---|---|---|---|
| M6-T1 | 打开 credit（发送侧限流） | `flow.go`、两侧 stream | `sent-consumed<=peerWindow`；窗口 1 时可观察到逐条放行 |
| M6-T2 | 接收侧 credit 上报 | 两侧 stream | 半窗口触发独立 `credit`；否则挂载到出站帧 |
| M6-T3 | pending 上限与 `DataLoss` | 两侧 stream | 对端无视窗口 → 丢帧 → `DataLoss`，流终止且不泄漏 |
| M6-T4 | `sub.Dropped()` 检测 | 两侧 reader | 注入慢消费者 → `DataLoss`（可用极小 channel 容量构造） |
| M6-T5 | 共享 keepalive 循环 | `keepalive.go`：最小堆 + 单 ticker | 1000 条空闲流只占 1 个 goroutine；`WithKeepalive(0,0)` 关闭 |
| M6-T6 | 保活超时判定 | 两侧 | 对端 goroutine 被冻结/杀进程 → 90s 内（测试用 200ms）判定并释放 |
| M6-T7 | deadline 传递 | `client_stream.go`、`server_dispatch.go` | `Connect-Timeout-Ms` → 服务端 `context.WithTimeout`；handler 看到 `DeadlineExceeded` |
| M6-T8 | 取消传播 | 两侧 | 客户端 `Close` → 服务端 ctx 取消；服务端取消 → 客户端错误 |
| M6-T9 | 重连语义 | `reconnect_test.go` | 重启 nats-server → 流以 `DataLoss`/`Unavailable` 终止，不挂起 |
| M6-T10 | 慢消费者组合测试 | `flow_test.go` | 慢客户端（每 10ms 收一条）+ 服务端发 1000 条 → 全部收到，无丢失 |
| M6-T11 | 窗口调优基准 | `bench_test.go`、`transport_bench_test.go`、`cluster_bench_test.go` | 窗口 1/16/64/0 的吞吐与内存对比，结论写入 design.md；inbox 屏障基准（`BenchmarkInboxBarrier`）作为 Q5a/Q5b 的决策依据；`cluster_bench_test.go` 用真实集群复测 Q5a 收益（需 `CONNECTNATS_CLUSTER_URL`，否则跳过） |

---

## 11. M7 运维与安全

| ID | 任务 | 产出 | 验收 |
|---|---|---|---|
| M7-T1 | `Service.Shutdown` 完整实现 | `server.go` | 退订 → 活跃流 `end`+`Unavailable` → 取消 ctx → flush → 等 handler 返回或 `ctx` 到期；并发/重复调用共享完成；期间不 panic、不泄漏；**不发任何 drain 广播**（无 goaway，见 ADR-020） |
| M7-T2 | 并发上限与拒绝语义 | `server.go` | 超限请求立即 `ResourceExhausted`，不建订阅；槽随流 `finalize` 释放 |
| M7-T3 | size 限制 | `connectnats.go`、两侧 | `WithReadMaxBytes`/`WithSendMaxBytes` 生效；超限 `ResourceExhausted`；`max_payload` 预检（`len(data)+len(headers)`） |
| M7-T4 | header 总量限制 | 两侧 | `open`/后续帧 header 超限 → `ResourceExhausted`；`WithHeaderMaxBytes`，默认 64 KiB |
| M7-T5 | subject 注入防护测试 | `security_test.go` | `>`、`*`、`$SYS.>`、错误前缀、token 数错误 → `Internal`，且服务端未建订阅（断言订阅数） |
| M7-T6 | `ServerInfo` / `ClientInfo` 完整 | `observability.go` | 字段齐全；与 `connecthttp` 的用法一致：调用返回后经 `NewClientContext` 可读、非本侧返回 `(nil,false)`、`ServerURL` 脱敏 |
| M7-T7 | 指标（可选） | `metrics.go` | 活跃流数、终止码分布、credit 等待次数；`WithMetrics` 回调接口，默认关闭 |
| M7-T8 | `WithLogger` | `connectnats.go` | 协议异常与 panic 有日志；日志字段含 `stream`、`procedure`、`subject`；默认关闭，不记录取消/deadline/`Unavailable` |
| M7-T9 | 两个实例 + queue group | `cluster_test.go` | 1000 次 unary 分布在两个实例；单条 bidi 全程只落一个实例 |
| M7-T10 | 优雅退出测试 | `shutdown_test.go` | `Shutdown` 期间的进行中调用返回 `Unavailable`；同 queue group 的替换实例上线后，同一客户端重试成功 |
| M7-T11 | 压缩端到端 | 两侧 + `connectgzip` | `open`/`ready` 协商出 gzip；只压缩 `msg` 与带消息的 `open`；`headers`/`end` 保持明文；`compressMinBytes` 两侧生效 |

---

## 12. M8 契约对齐与发布

| ID | 任务 | 产出 | 验收 |
|---|---|---|---|
| M8-T1 | 契约测试骨架 | `conformance_test.go`：同一组用例对 `connectinprocess` 与 `connectnats` 各跑一遍 | 两者结果一致（`io.EOF`、code、details、header/trailer） |
| M8-T2 | 与 `connecthttp` 行为对比表 | 文档表格 | 差异项（bidi 前提、流控单位、`Send` 返回保证、可靠性、重试、GET）明确列出 |
| M8-T3 | 基准与回归 | `transport_bench_test.go`、`benchstat` | unary QPS、单流吞吐、ping-pong 延迟有基线数字（design.md §15.4） |
| M8-T4 | README 与文档定稿 | README、docs/* | 与最终 API 一致；示例可编译（`Example*` 测试） |
| M8-T5 | `go doc` 示例 | `example_test.go` | `go test -run Example` 通过（示例无 `Output`，编译即验证 API） |
| M8-T6 | 移除 `replace` | `go.mod` | 用已发布 connect v2 版本编译通过 |
| M8-T7 | 版本与 CHANGELOG | `CHANGELOG.md` | 记录 `v0.1.0` 已知限制（at-most-once、无 chunk、bidi experimental） |
| M8-T8 | 发布检查 | 清单 | 见 §15 |

---

## 13. 测试矩阵

### 13.1 一元的

| ID | 用例 | 期望 |
|---|---|---|
| U1 | 正常调用 | 返回响应，`Receive` 第二次 EOF |
| U2 | handler 返回带 details 的错误 | 客户端 `errors.As` 得到 `*connect.Error`，details 完整，`IsRemote()` 为真 |
| U3 | request header / response header / trailer 往返 | 值、多值、`-Bin` 全部一致 |
| U4 | 请求消息为空（零值 proto） | 正常 |
| U5 | 无服务实例 | `Unavailable` |
| U6 | 客户端 deadline 早于服务端处理 | `DeadlineExceeded` |
| U7 | 客户端 ctx 取消 | `Canceled`，服务端 ctx 也被取消 |
| U8 | handler panic | `Internal`，进程不崩 |
| U9 | 服务端返回 0 条响应 | `Unimplemented("unary stream has zero messages")` |
| U10 | 服务端返回 2 条响应 | `Unimplemented("unary stream has multiple messages")` |
| U11 | 请求 0 条（`Has-Message=0` 且 `close-send`） | 服务端 `Unimplemented` |
| U12 | 请求 2 条 | 服务端 `Unimplemented` |
| U13 | 未知 procedure | unknown handler 或 `Unimplemented` |
| U14 | 两个实例 | 负载分散到两者 |
| U15 | 客户端只调用 `Receive`（不 `Send`） | 仍然完成 open，服务端正常派发 |
| U16 | 响应 trailer 多值 + `-Bin` | `Receive` 返回 EOF 后全部可见，且 header 中无 `Connect-Trailer-*` |

### 13.2 服务端流

| ID | 用例 | 期望 |
|---|---|---|
| SS1 | N=1 / N=1000 | 全部收到后 EOF |
| SS2 | 中途返回错误 | 已发消息 + 错误 |
| SS3 | 客户端 `Close` | 服务端 ctx 取消，无泄漏 |
| SS4 | 慢客户端 | 服务端被 credit 阻塞，无丢失 |
| SS5 | 客户端 deadline | 双方 `DeadlineExceeded` |
| SS6 | 响应 header 在首条消息可见 | 是 |

### 13.3 客户端流

| ID | 用例 | 期望 |
|---|---|---|
| CS1 | N=1 / N=1000 | 正常 |
| CS2 | 服务端提前返回错误 | 客户端 `Send` → EOF，`Receive` → 错误 |
| CS3 | 0 条请求 + `close-send` | 服务端 EOF，返回正常响应 |
| CS4 | 服务端 0 条响应 | `Unimplemented` |
| CS5 | 未 `close-send` 就 `Receive` 响应 | 正常（服务端不等 EOF 也能发） |
| CS6 | 客户端流中途取消 | 服务端 ctx 取消 |

### 13.4 双向流

| ID | 用例 | 期望 |
|---|---|---|
| B1 | 交错 echo ×10k | 全部往返，无死锁 |
| B2 | 服务端先发 | 客户端 `SendHeaders` 后 `Receive` 成功 |
| B3 | `CloseSend` 后服务端继续发 100 条 | 客户端全部收到，credit 持续有效 |
| B4 | 服务端发 3 条后返回错误 | 客户端收 3 条再收错误 |
| B5 | 双向各 1000 条并发 | 无死锁，计数一致 |
| B6 | 0/0 | 双方 EOF |
| B7 | 只发不收 + ctx 超时 | `DeadlineExceeded` |
| B8 | `close-send` 后又发 `msg` | 服务端 `Internal` |
| B9 | `end` 前已入队的消息 | 客户端全部收到再 EOF |
| B10 | 中途 panic | `Internal` |

### 13.5 故障与协议滥用

| ID | 用例 | 期望 |
|---|---|---|
| F1 | 序号缺口 | `DataLoss` |
| F2 | 慢消费者丢帧 | `DataLoss` |
| F3 | 重连（重启 server） | `DataLoss` 或 `Unavailable`，不挂起 |
| F4 | 保活超时 | 90s（测试 200ms）内释放 |
| F5 | 未知帧名 | `Internal` |
| F6 | 缺 `Connect-Frame` | `Internal` |
| F7 | 错误 subject（`>`、`$SYS.>`） | `Internal`，未建订阅 |
| F8 | 未知 codec | `Unimplemented` |
| F9 | 消息超过 `max_payload` | `ResourceExhausted` |
| F10 | `end` 负载非法 JSON | `Internal` |
| F11 | `end` 未知 code（如 `code_99`） | `Unknown`，但 message/details 保留 |
| F12 | 重复 `ready` | `Internal` |
| F13 | header 含 CR/LF | `InvalidArgument` |
| F14 | 服务端 `Shutdown` 期间调用 | `Unavailable` |
| F15 | 并发超过上限 | `ResourceExhausted` |
| F16 | 前缀重叠的两个服务同时挂载 | `open` 只被正确的服务处理一次，另一订阅静默丢弃 |
| F17 | 缺 `Connect-Protocol-Version` | `InvalidArgument` |
| F18 | `Connect-Protocol-Version: 2` | `Unimplemented` |
| F19 | `Connect-Compressed: 1` 但编码为 `identity` | `Internal` |
| F20 | `reqInbox` 上出现 `Connect-Res-*` | `Internal` |
| F21 | `end` 超限（错误 details 巨大） | 先丢 details；仍超限则去 metadata 与 message、保留原 code，且无 metadata |
| F22 | 无服务实例（`Status: 503` 状态消息） | `Unavailable`，不判 `Internal` |
| F23 | 版本不符时 `end` 先于 `ready` 到达 | `Receive` 返回 `Unimplemented`，reader 不卡在等 `ready` |
| F24 | 非 503 的 `Status` 状态消息（如 `Status: 408`） | `Unavailable`，日志含 `Status`/`Description` |

### 13.6 基础设施测试

| ID | 内容 |
|---|---|
| I1 | 1000 个并发空闲流：goroutine 数、内存、订阅数在预期内 |
| I2 | `goleak`：每种流型正常结束/取消后无残留 goroutine |
| I3 | `-race`：全部集成测试 |
| I4 | fuzz：`FuzzParseFrame`、`FuzzDecodeEndStream` 各 30s |

---

## 14. CI 门禁

> 2026-12-02 裁决：仓库没有 remote 期间，CI 与 nightly 未运行，下列命令以本地执行形式生效。**同日已配置 remote `github.com/chenjpu/connectnats`，`ci` 首次运行全绿（含 `-race`）；nightly 仍待运行与守卫（V2-P16-B）。** 本地命令保留为 push 前的自检。

```yaml
# 必需
go build ./...
go vet ./...
golangci-lint run
go test -race -count=1 ./...
go test -run Example ./...        # 文档示例可编译
```

附加（可 nightly）：

- `go test -race -run TestCluster -count=3 ./...`（抖动检测）
- `go test -fuzz=FuzzParseFrame -fuzztime=30s`
- `go test -bench=. -benchmem` + `benchstat` 对比 `main`

合并前检查：

- [ ] 新增导出标识符有 doc comment。
- [ ] 新增行为有测试；修复 bug 有回归用例。
- [ ] 无 `time.Sleep` 轮询（除测试内的同步点）。
- [ ] 无未关闭的订阅/goroutine。
- [ ] `protocol.md` 若变更，版本号与 changelog 同步。

---

## 15. 发布清单（v0.1.0，历史记录；1.0.0 见 [v1.0-release-checklist.md](v1.0-release-checklist.md)）

- [x] 全部里程碑任务勾选。
- [x] 测试矩阵 U/SS/CS/B/F/I 全绿。
- [x] `go.mod` 移除 `replace`。
- [x] `README` 的状态标记从「设计阶段」改为「实验性实现」。
- [x] 文档中所有 `TODO` 已解决或转为 issue。
- [x] 已知限制写进 README 与 `CHANGELOG.md`：
  - core NATS at-most-once；
  - 单条消息 ≤ `max_payload`；
  - bidi experimental；
  - 不支持断点续传；
  - `allow_responses` 默认 1 条，流式需调整权限。
- [ ] ~~打 tag `v0.1.0`~~。2026-12-02 裁决：本地 tag 已删除（从未推送），该版本不发布；指向的 commit `611766f` 仍保留在 `main` 历史中，1.0.0 是第一个发布版本。

---

## 16. 建议排期（单人有经验开发者）

| 里程碑 | 预估 | 说明 |
|---|---|---|
| M0 | 0.5 周 | 主要是 CI 与测试辅助 |
| M1 | 1 周 | 纯逻辑，测试密度最高 |
| M2 | 1 周 | dispatch 与 finalize 的并发细节最费时 |
| M3 | 1 周 | 状态机与 503 处理 |
| M4 | 1 周 | 复用 M3 的 reader |
| M5 | 1 周 | 终止顺序与竞争是重点 |
| M6 | 1.5 周 | 故障注入与保活调优 |
| M7 | 1 周 | 安全与 Shutdown |
| M8 | 0.5 周 | 契约、基准、文档 |
| 合计 | ≈ 8.5 周 | 不含 review 往返与外部依赖等待 |

若 bidi 需要延后，可把 M5 移到 `v0.2.0`：M6 的 credit 仍可在单向流上先落地，不影响后续加入 bidi。

---

## 17. 跟踪表

| 里程碑 | 任务数 | 已完成 | 备注 |
|---|---|---|---|
| M0 | 8 | 8 | 模块、测试辅助、lint、CI、goleak |
| M1 | 11 | 11 | wire 层含压缩协商与 end-stream message；基准已记录 |
| M2 | 9 | 9 | Mount/dispatch/`serverStream`；一元成功、错误、trailer、提前终止、并发超限、panic 均有用例 |
| M3 | 13 | 13 | `Transport`/`NewClientStream`、后台 reader、ready 握手与出站排队、503 状态消息、opening 取消宽限期、提前终止；一元端到端与 `ClientInfo` 均有用例 |
| M4 | 10 | 10 | 服务端流 N=1/1000、客户端流 N=1/1000、`WithWindow(2)` 窗口路径、提前错误、双值/二进制/空值 trailer、中途取消 |
| M5 | 10 | 10 | bidi experimental：10k 交错 echo、`CloseSend` 后继续收、服务端 `Receive` EOF 后继续发、`close-send` 后 `msg` 判 `Internal`、终止顺序、`finalize` 单次、双向首发、0/0 流、deadline 解除 Send 停滞；顺带修掉 credit 只在 `credit` 帧解析的死锁（ADR-026） |
| M6 | 11 | 11 | 窗口/credit 双侧限流、超窗与慢消费者判 `DataLoss`、共享 keepalive 循环（每 Transport/Service 至多 1 个 goroutine）、双侧超时判定、deadline 发 `end`、`Close` 取消传播、NATS 重启后 `Unavailable`、窗口 1/16/64/0 基准（结论写入 design.md §8） |
| M7 | 11 | 11 | `Shutdown`：退订 → `end`+`Unavailable` → 取消 ctx → flush → 等 handler；并发调用共享完成；滚动重启下客户端重试落到替换实例；并发上限拒绝在建订阅前生效；size / `max_payload` 上限与压缩后字节判断；单帧 header 预算（默认 64 KiB，两侧）；subject 注入防护（通配符/系统 subject/错误前缀不建订阅）；`ServerInfo`/`ClientInfo` 字段、脱敏与查找语义；`WithLogger` 只记协议异常与 panic；双实例 queue group 分摊 unary、bidi 粘性；压缩端到端（控制帧明文、阈值两侧生效）；`WithMetrics` 回调（成对起止、终止码、credit 阻塞） |
| M8 | 8 | 8 | 契约测试：同一组用例（unary EOF、错误 details、header/trailer、三种流）在 `connectinprocess` 与 `connectnats` 上结果一致；与 `connecthttp` 的差异表（全双工前提、字节 vs 条数流控、`Send` 保证、可靠性/重试/GET）；发布基线（unary QPS、bidi ping-pong、服务端流吞吐）；README/docs 与最终 API 定稿；可编译的 `Example*`；移除 `replace`，用已发布 v2.0.0 编译与跑测通过；`CHANGELOG.md` 记录 v0.1.0 与已知限制；发布清单勾选 |
| 合计 | 91 | 91 | |

---

## 18. v0.2 迭代

差异分析、协议状态转换表与实施计划见 [`v0.2-gap-analysis.md`](v0.2-gap-analysis.md)。本节只登记任务 ID 与状态，避免两处描述漂移。

| 任务 ID | 内容 | 状态 |
|---|---|---|
| V2-P0-1 | `CreditBlocked` 回调移出流锁，补 `Close` 重入与 `TryLock` 测试 | 已完成 |
| V2-P0-2 | 补齐两侧状态转换表、迟到帧语义与表驱动负向测试 | 已完成 |
| V2-P0-3 | 结果不确定性语义表与“业务已提交、响应丢失”测试 | 已完成 |
| V2-P0-4a | 每流 pending 字节预算（`WithStreamMaxBytes`，默认关闭；`WithWindow(0)` 时必须显式设置；`WithReadMaxBytes` 默认 4 MiB） | 已完成 |
| V2-P0-4b | 客户端活跃流上限（复用 `WithMaxConcurrentCalls`，默认 1024，`0` = 不限）与 `StreamEnded` 的 pending 快照指标 | 已完成 |
| V2-P1-1 | `Transport.Close`/`Shutdown`，supersede ADR-022（评审编号 V2-P5） | 已完成 |
| V2-P1-2 | 客户端 inbox 多路复用：池订阅 + token demux + 每流有界队列（评审编号 V2-P6） | 已完成 |
| V2-P1-2b | 服务端请求 inbox 池化：实例级通配 + 服务端 `routeToken`；协议升至 v2 硬切（评审编号 Q5b，ADR-029；「v2」是原型期编号，1.0 已收口为唯一 v1，见 §19 总注记） | 已完成 |
| V2-P1-3 | 指标补齐（pending、open latency、dropped、protocol errors） | 已完成 |
| V2-P1-4 | 故障注入：`ready` 前服务端退出、业务提交后实例失联（`fault_test.go`）；夜间 1h 长稳（`soak_test.go` + `nightly.yml` 的 soak job）；hub/leaf 拓扑按 2026-12-02 裁决搁置 | 已完成 |
| V2-P1-5 | 版本策略：v1.0.0 前不承诺跨版本兼容（不维护双版本、不做能力协商与兼容矩阵）；非 v2 的 `open` 以 `Unimplemented` 拒绝；新旧互通测试不做 | 已完成 |
| V2-EX-1 | 可运行示例（参考 connect-go 的 `internal/example`）：`.proto` + 生成代码 + `server`/`client` 命令 + 进程内 NATS 测试 | 已完成 |
| V2-P1-6 | bidi 退出 experimental（ADR-030）：README、包文档、`design.md`、示例注释与 CHANGELOG 同步；无 API/线协议变化 | 已完成 |
| V2-P1-7 | 外部服务端基准档：`transport_bench_test.go` 新增 `*External` 基准（`CONNECTNATS_BENCH_URL` 门控，`CONNECTNATS_BENCH_PARALLELISM` 调整并发），用于对比进程内与跨进程 loopback 的每调用成本；未设置环境变量时跳过，`go test ./...` 仍无外部依赖 | 已完成 |
| V2-P1-7b | 记录外部档实测：顺序/并发两组数据、HTTP 与两消息地板对比、Q3/Q4 的量级边界（`decisions.md` 的「Q3/Q4 前置实测」一节）；结论是 v3 相对 HTTP 只追平，收益来自去掉 `ready` 屏障 | 已完成 |

门禁：每个任务单独提交、diff ≤ 600 行、提交标题含任务 ID；协议/流控/生命周期改动先补测试；性能相关改动必须附前后基准。

## 19. v0.3 迭代（Unary v3）

> **历史编号（2026-12-05 总注记）**：本章及其子节的「版本 2 / 版本 3 / 协议升至 v2 硬切」均为**原型期编号**。1.0 已收口为唯一 v1（一元单消息、流式帧，`Connect-Protocol-Version: 1`），收口过程见 §19.2 与 `decisions.md`「Q4 补充」；历史编号保留原样，不再作为当前口径。

范围与裁决见 `decisions.md` 的 Q4（协议版本 3 硬切）与 Q3（取消按 D′ 推进）两节；线格式见 `protocol.md` §13.1。本节只登记任务 ID 与状态。

| 任务 ID | 内容 | 状态 |
|---|---|---|
| V2-P10-A | 协议版本 3 是硬切：不互通、不双解析、不做能力协商；回滚靠版本控制整体回退（`3d57692`） | 已完成 |
| V2-P9-D1 | 记录取消路径的放大维度（`_cancel.>` 普通订阅导致 N 倍投递，ACL 挡不住，缓解条件是 O(1) 无分配 handler） | 已完成 |
| V2-P9-A | v3 单消息一元客户端：`v3.go` 线格式常量 + `v3_client.go`；`clientCall` 接口让池化 demux 同时接纳帧式流与单消息调用 | 已完成 |
| V2-P9-B | v3 单消息一元服务端：`v3_server.go`、结构判别与双向硬切、每服务 `_cancel.>` 常数订阅、双侧 Metrics | 已完成 |
| V2-P9-C | v3 用例：往返、方法错误、元数据与 trailer、压缩、no responders、客户端取消、双副本取消、双向硬切、流式不变、指标配对 | 已完成 |
| V2-P10-B | 文档收尾：`protocol.md` §13.1（线格式、硬切、`_cancel` 保留语义、取消寻址的三角约束）、§4.1 标注 `cancel` 帧仅属 v2、§14 补 v3 条目；`decisions.md` Q3 补充（帧/subject/扇出不可兼得、`$` 前缀实测） | 已完成 |
| V2-P10-C | `TestCancelSubjectDoesNotOverlapMethodSubjects` 锁定「名为 `_cancel` 的方法与取消 subject 互不投递」；`protocol.md` §14 补条目 21–28（v3 检查清单）；本节登记 v0.3 任务 | 已完成 |
| V2-P9-D | 基准与结论：`transport_bench_test.go` 新增对称的 v2/v3 基准（进程内一对、外部双连接一对、并行档，后者沿用 `CONNECTNATS_BENCH_URL`/`CONNECTNATS_BENCH_PARALLELISM` 门控）与取消成本基准（`BenchmarkCancelPublish`、`BenchmarkCancelDispatchMiss`）；`decisions.md` 的「Q3 实测结论」记录门槛口径（消息数为主判据、饱和吞吐 ≥1.6×、顺序不回归）与结果（2.50× / 2.0–2.3× / 1.18–1.30×） | 已完成 |
| V2-P10-D | 把 §13.1 的 subject 约束落到实现层：v3 的 `Mount` 拒绝 `_cancel/<子路径>` 形态（`reservedCancelMethod`），v2 不受影响；`_cancel` 本身仍合法。proto 层挡不住（`protoc` 接受首下划线标识符，`buf lint` 只是 lint），故校验放在 `Mount` | 已完成 |

`v0.2.0` tag 与 Release 仍整体暂缓，依赖 CI 与集群验收。版本 3 原型最终没有单独发版：§19.2 把它与版本 2 的帧形态合并为唯一的 v1，1.0.0 是唯一发布点。

### 19.1 v3 原型缺陷修正（2026-12-02）

原型验收后发现三处与 v2 语义不对称的缺陷，均不影响线格式，单独修正。

| 任务 ID | 内容 | 状态 |
|---|---|---|
| V2-P11-A | `Shutdown` 与排空纳入 v3 一元调用：为每个在途调用发布 `Unavailable` 作为唯一响应、取消 handler ctx、等 handler 退出后才返回；登记与 `closed` 同锁，避免排空开始后仍启动 handler | 已完成 |
| V2-P11-B | 服务名嵌套时 v3 只让属主订阅应答：`Mount` 建 `subject → 属主服务名` 表，非属主在解码前丢弃；修正同一请求被执行两次（v2 由 `errServiceMismatch` 保证） | 已完成 |
| V2-P11-C | v3 的拒绝状态发布前校验回复地址（`validateInbox`），非法地址丢弃并记 `msgDroppedStatus`；与 v2 的 `reject` 对齐，避免服务端向任意 subject 发布 | 已完成 |
| V2-P11-D | 记录取消的可信边界：v3 的 `streamID` 来自请求 `Reply`（v2 的 `routeToken` 只在私有的 `ready` 里），取消不绑定调用者，`dispatchCancel` 不校验服务 token 故跨服务可达；有效边界只有 NATS 账号/ACL，另记录「调用者段 + ACL」这一未实现的将来选项与待确认项 | 已完成 |
| V2-P11-D1 | 记录取消信任边界的部署前提（一个应用一套账号、不同应用隔离；调用方 subscribe 仅限自己的 inbox），据此把冒名取消从「需账号隔离才成立」降级为「前提成立时不可达」；残余风险为同应用内被攻陷的客户端与凭据泄露，只剩「网关是否限流 `_cancel.>`」待确认 | 已完成 |
| V2-P11-E | 把版本 3 的定位写进 v0.2.0 的发布面：README 增加「协议版本 3（原型）」小节与 `WithProtocolVersion3` 选项、状态块注明；CHANGELOG 记入 `[Unreleased]` 新增与升级说明；发布清单增加「Release notes 声明 v3 定位」条目。口径为原型、默认关闭、仅一元、与 v2 一元硬切不互通，性能数字标注 loopback | 已完成 |

### 19.2 v1 收口（V2-P12，2026-12-01）

把 §19/§19.1 的原型并入唯一 v1：一元 = 单消息，流式 = 帧，两者都声明 `Connect-Protocol-Version: 1`；删除版本 2 的帧式一元入口与版本 3 的编号。裁决见 `decisions.md`「Q4 补充」，线格式见 `protocol.md` §13。每步的验收都是 `gofmt`、`go vet`、`go test ./...`、`golangci-lint` 全绿，单次提交 ≤600 行。

| 任务 ID | 内容 | 状态 |
|---|---|---|
| V2-P12-C0 | micro（`$SRV`）兼容推迟到 1.0 之后，以 opt-in 适配器交付；1.0 不新增任何 `$SRV` 订阅、选项或测试（`2fd36fb`）；该项随后被 2026-12-02 追加裁决推翻，micro 计入 1.0.0，见 V2-P13-E | 已完成 |
| V2-P12-C1 | 一元默认走单消息；保留仅测试可见的 `withLegacyUnaryFrames()` 作为过渡，供尚未迁移的帧式一元用例使用（`dffcf5b`） | 已完成 |
| V2-P12-C2 | 单消息一元向帧路径看齐：未知过程走 unknown handler，版本/codec/encoding 的错误码与帧路径一致，响应编码走 `negotiateCompression`；新增 `singlemessage_test.go` 驱动，迁移 frame 一元用例（`9f5978a`、`f3fd99f`、`9477c42`） | 已完成 |
| V2-P12-C3 | 单消息形态的拒绝路径：`rejectUnaryRequest` 记 WARN、拒绝状态只发往通过 `validateInbox` 的地址；迁移 `size`/`observability`/`security`/`server_pool` 与 Mount 配置用例（`1636da9`、`38051ba`、`e73c667`） | 已完成 |
| V2-P12-C4 | 删除 legacy 帧式一元：跨形态用例、`legacy_test.go` 与 `withLegacyUnaryFrames`；版本号固定为 `1`，删 `WithProtocolVersion3`、`2`/`3` 字面量与 `v3_*` 文件名；新增 `TestServerRejectsFrameUnaryOpen`（`047b75c`、`69e4c48`、`c74ebbd`、`10bd1e2`） | 已完成 |
| V2-P12-C5 | 发布面统一为 1.0.0：README、CHANGELOG、`decisions.md` 的 Q3/Q4 补充、发布清单改为 `v1.0-release-checklist.md`；`protocol.md` 与实现一致（本节） | 已完成 |

### 19.3 micro 适配器（V2-P13，2026-12-02）

1.0.0 的 opt-in 能力（2026-12-02 追加裁决：计入 1.0.0）。设计见 `docs/micro-adapter.md`；默认关闭，关闭时订阅足迹与行为不变。每步验收同 §19.2。

| 任务 ID | 内容 | 状态 |
|---|---|---|
| V2-P13-A | 冻结适配器取舍：发布全部 Mount 服务、一条流 = 一次请求、`$SRV.>` 只需 subscribe、version 必填、`Internal` 计入错误；`micro-adapter.md` §2.2 补 `nats.go v1.56.0` 实测 JSON（本节） | 已完成 |
| V2-P13-B | `WithMicroDiscovery` / `MicroConfig` / `MicroServiceInfo`、`$SRV.>` 单订阅、PING/INFO 应答、发布名与 version 校验（发布名规则后由 V2-P16-I 修正）、Mount 回滚（`07ad26c`） | 已完成 |
| V2-P13-C | STATS 应答、按 procedure 的内部计数器、与用户 `Metrics` 组合（不重复回调）（`66f7955`） | 已完成 |
| V2-P13-D | 端到端测试（`micro_test.go`）、README 与 doc comment、`CHANGELOG` 条目与发布清单证据（本节） | 已完成 |
| V2-P13-E | 追加裁决：micro 计入 1.0.0——`CHANGELOG` 条目移入 `[0.9.0]（未发布）/ 新增`（预览期标题，1.0.0 时改名）、README 与 `micro-adapter.md` 状态、`decisions.md` Q8 追加裁决、发布清单证据行（本节） | 已完成 |

### 19.4 复盘跟进（V2-P14，2026-12-02）

来自 1.0 复盘的 A 档（不需要外部条件）。目标是把「只在某台机器上成立」的东西固化成仓库里的事实。

| 任务 ID | 内容 | 状态 |
|---|---|---|
| V2-P14-A | 异地备份：`git bundle create` 到仓库外介质 | 已取消（2026-12-02 裁决：GitHub remote 已覆盖整机故障，接受托管方风险；见 `decisions.md`「备份裁决」） |
| V2-P14-B | micro 线上形状回归：`micro_wire_test.go` 以字面量断言 PING/INFO 字节与 STATS 两级键序，防 `nats.go/micro` 漂移 | 已完成 |
| V2-P14-C | `docs/dev-environment.md`：工具链路径、PowerShell 门禁命令、换行与编码、提交签名、`-race` 替代路径 | 已完成 |
| V2-P14-D | 三份 RFC 输入文档移出仓库，归档到 `E:\Opensource\rpc-labs\_archive\v0.2-rfc-inputs\`，`decisions.md` 记录路径 | 已完成 |
| V2-P14-E | 在 WSL 上跑通 `go test -race`，结果与命令写入 `dev-environment.md`，发布清单 §2 的 `-race` 行补本地证据；顺带修复 `TestCommittedButCanceled` 在 `opening` 宽限期内取消导致的不稳定 | 已完成 |

### 19.5 发版前复核跟进（V2-P15，2026-12-02）

来自 1.0 发版前与 connect-http / connect 生成代码的逐项对照。结论是「无重大契约出入」；差异属于传输能力边界与可观测字段，用测试与文档钉住。

| 任务 ID | 内容 | 状态 |
|---|---|---|
| V2-P15-A | 把 `TestConformance` 从 6 个用例扩到 19 个：错误清洗三类、零响应与空消息、大消息、超长错误、deadline、取消、服务端流空响应/先消息后错误、`CloseSend` 后 `Send`、200 条客户端流 | 已完成 |
| V2-P15-B | 错误降级保留原 code（丢 metadata/message，不再改成 `resource_exhausted`）；一元错误 header 副本截断到 1 KiB（完整 message 在正文）；handler 零响应统一为 `Unimplemented`；补单元测试 | 已完成 |
| V2-P15-C | 导出 `connectnats.ProtocolName`，替代未导出的 `protocolName`；文档说明按协议分支的拦截器/指标需要这一支 | 已完成 |
| V2-P15-D | `README` 新增「与 connect-http 的差异」；`design.md` §7.8 补齐互操作、`Protocol`/`PeerAddr`/`TransportInfo`、metadata 形状、一元基数与并发闸门；说明 `Register` 必须在 `Mount` 前 | 已完成 |
| V2-P15-E | 同步 `protocol.md` §7.2/§10.1、`decisions.md` ADR-017、`CHANGELOG.md` 与发布清单证据 | 已完成 |

### 19.6 发版前待处理（V2-P16，2026-12-02）

来源：1.0.0 复盘。结论是代码层面已达到 1.0，发布层面还缺三样东西：可安装的模块路径、非空洞的 CI/nightly 证据，以及几条生产语义的端到端证明。下列任务只覆盖 1.0.0 发版前必须裁决或补证的事项，不包含 v2.x 方向（JetStream、chunk、byte credit、拓扑）。

| 任务 ID | 优先级 | 内容 | 验收标准 | 状态 |
|---|---|---|---|---|
| V2-P16-A | P0 | 模块路径迁移到 `github.com/chenjpu/connectnats`；配置 `origin`；干净模块缓存验证 `go get`；首次 `ci` | `go get` 成功；`ci` 全绿；发布清单 §2 的 remote/CI 行有证据 | 已完成（`f62362f`；`go get` 解析到 `v0.0.0-20261202022231-f62362f064c4`；run `46794608389` 四 job 全绿） |
| V2-P16-B | P0 | nightly 自包含 3 节点：`nats:2` 容器（`docker run` 起 route 互联，见 `decisions.md`「nightly 集群证据裁决」）；就绪与 route 数校验；`CONNECTNATS_REQUIRE_CLUSTER=1` 禁止 skip；secrets 仅作真实部署覆盖 | nightly 的 `cluster` job 实际执行 `TestCluster*`；部署不可达时失败而非 skip | 已完成（run `46804079478`，`cluster` job 全绿：3 节点 route 校验 + `go test ./...` + Cluster bench）。当日 03:17 UTC 的计划运行没有产生，改用 `push`（仅改本文件）触发；首跑暴露两个真问题并已修：`services.options` 是 docker-create flag 而非容器参数（改为 `docker run`），varz 的 JSON 带空格导致 `grep '"routes":'` 永不匹配（改为 `python3` 解析） |
| V2-P16-C | P1 | 一元丢响应：文档写明「一元必须带 deadline」；裁决是否增加看门狗或超时选项；补测试覆盖有 deadline 的丢响应，并记录无 deadline 的行为边界 | README/protocol 规则；测试在 `-count=3` 稳定；若新增 API，doc/CHANGELOG 同步 | 已完成（不加看门狗，见 `decisions.md`「一元丢响应裁决」；`TestUnaryLostResponseHonorsDeadline`、`TestUnaryWithoutDeadlineBlocks`，`-count=3` 通过；README §结果不确定性、`protocol.md` §10.1、`design.md` §8.4 已写规则） |
| V2-P16-D | P1 | 受限账号 ACL e2e：用 nats-server `Accounts`/`Users` 覆盖一元、流式、`_cancel`、响应 inbox；`WithMicroDiscovery` 的 `$SRV.>` 权限单独验证 | 正路径通过；错误权限的失败模式有断言或记录；`design.md` §12.2 与实际一致 | 已完成（`acl_test.go` 四流型 + 取消正路径；客户端响应池/服务端方法 subject/`$SRV.>` 拒绝 → `Mount`/`NewTransport` 返回 `PermissionDenied`；发布拒绝 → `DeadlineExceeded`；`Mount` 增加 flush 后拒绝检查；`micro.go` 与 §12.2 权限说明已修正） |
| V2-P16-E | P1 | 重连恢复：服务端允许重连，NATS 重启后新一元/流式调用成功、旧流 `Unavailable`；覆盖池化订阅的自动重订阅 | `TestCallsResumeAfterNATSRestart` 等 `-count=3` 通过；`design.md` §8.4 更新 | 已完成（`960ccd7`；同端口重启，重连后新一元与服务端流均成功，旧流仍以 `Unavailable` 结束） |
| V2-P16-F | P1 | 尺寸与默认值：有效读上限 = `min(WithReadMaxBytes, conn.MaxPayload())`；在 `NewTransport`/`Mount` 校验或告警；裁决 `WithMaxConcurrentCalls`/`WithStreamMaxBytes` 默认值；统一 README 的 1 MB/4 MiB 口径 | 裁决记录在 `decisions.md` 或 ADR；配置校验测试；文档给出内存公式 | 已完成（默认值不动，见 `decisions.md`「尺寸默认值裁决」；`warnReadLimitAboveMaxPayload` + `TestReadLimitAboveMaxPayloadWarns`；README「尺寸与内存预算」与 `design.md` §12.3 给出有效上限与 `WithWindow × readMax` / `maxConcurrent × 每流` 公式） |
| V2-P16-G | P2 | 文档漂移与冻结边界：修正 README 的 `-race` 表述、`development-plan` §1 的 micro 非目标、`doc.go` 的里程碑措辞；`protocol.md` 增加「什么会触发 v2」 | 旧描述 grep 为空；文档互链一致 | 已完成（`doc.go` 去掉「milestone by milestone」并补一元必须带 deadline、有效接收上限；README 补 `-race` 需 cgo/WSL 与提交前门禁；§1 非目标改为「micro 服务注册与端点模型」；`protocol.md` 新增 §13.6「什么会触发 v2」；`v0.1.0` 七处失效引用全部改为「未发布 / 提交 `611766f`」，`CHANGELOG` 的 0.1.0 条目标注未发布） |
| V2-P16-H | P2 | 真实流量：至少一个内部服务 dogfood 一周，或 24 小时 soak；记录 p99、`DataLoss`/`Unavailable`/`ResourceExhausted`、内存与 goroutine | 报告落到 `docs/` 或发布清单证据列 | 待办（需部署环境） |
| V2-P16-I | P1 | micro 发布名：初版要求 service 名是单 token，而生成代码的 token 恒含 `.`，标准 protobuf 服务启用适配器即被 `InvalidArgument` 拒绝；改为默认点换横线，`MicroServiceInfo.Name` 可覆写，归一化后重名 `Mount` 拒绝；示例开启发现并补命名建议与排查顺序 | 生成代码零配置可被 `nats micro ls` 看到；重名与非法覆写返回 `InvalidArgument`；文档与示例同步 | 已完成（`TestMicroDerivesDashedServiceName`、`TestMicroRejectsDuplicatePublishedName`、`TestMicroRenamesService`；`micro-adapter.md` §4.3/§4.3.1/§11、README、`example/`、CHANGELOG 与 decisions Q8 已同步；顺带修正 §7/§10 里「应答不需要发布权限」的错误表述） |
| V2-P16-J | P2 | 本地并发压测证据：10/50/100 并发，四方法等分，每档 100s；记录总/分方法 rps 与 p50/p99，并注明 loopback、单机、非跨机器承诺 | 发布清单 §2 有可比对的数字与口径；不得把单接口与多方法数字横比 | 已完成（7,843,749 次调用 0 错误；数据与观测见 `v1.0-release-checklist.md` §2.1） |
| V2-P16-K | P1 | 预览期定位：README/`CHANGELOG`/发布清单改为 `v0.9.0` 预览，soak 记为未通过，补 issue 反馈入口；第 3 节发布动作推迟到反馈期后 | 三处文案一致；不打 tag、不建 Release | 已完成（`25d0b33`；soak 行已在 1h 复验后更新为通过。2026-12-05 追加裁决：预览期**不打任何 tag**，原先预留的 `v0.9.0` 改为 `[0.9.0]（未发布）` 标题，锚点用 `main` 提交与 `trustlab` 证据） |
| V2-P16-L | P0 | soak 判据：瞬时 goroutine 数由在飞流支配（每次调用 4–6 个），阈值 8 小于噪声；改为停负载、等在飞调用退完再采样，阈值不放宽 | 静止态两次采样差值 0 或个位数，且与时长无关 | 已完成（`5200b92`；10s 普查 44–66 无趋势；本机 3m 与 8m 均 29 → 29、heap 2 MiB → 2 MiB；1h 已由 run `47007005925` 复验通过，`soak` job 60.8m success） |
| V2-P16-M | P0 | 取消的负向测试：伪造 streamID、重放、跨服务取消、取消风暴；把 Q3「取消的可信边界」的部署前提写成可断言用例 | 每个负向用例的失败模式有断言；`protocol.md` §13.3 与 `acl_test.go` 一致 | 已完成（`2088b2e`；六类用例见 `cancel_negative_test.go`。补用例时发现并修掉一处真实缺口：`dispatchCancel` 原先不比对 subject 里的 service token，同一 `Service` 挂多个服务时跨服务取消可达；现按调用的注册服务名限定作用域，理由见 `decisions.md`「取消的服务 token 收紧」。`protocol.md` §13.3 与 §14 条目 31 已同步） |
| V2-P16-N | P1 | 终止与清理不变量：终止原因不被覆盖、cleanup 幂等、metrics 只结束一次、goroutine/路由/池映射释放；新增 `docs/stream-lifecycle.md` | 并发终止矩阵（连接关闭 / deadline / cancel / peer end 同时发生）有测试；`cancelRoutes`（`sync.Map`，`server.go:94`）要可观测——计数或测试钩子，断言 handler 结束与并发终止后归零，否则「路由映射已释放」无法断言 | 已完成（`b8bf6b7`；`termination_matrix_test.go` 覆盖四流型 × deadline/cancel/连接关闭/`Service.Shutdown`/`Transport.Close` 五原因，测试内 `syncMapLen` 对 `cancelRoutes`/`poolRoutes`/`routes` 计数，无需生产钩子；矩阵发现并修复一元 `abort` 不发布取消、一元对端取消记 `Unknown` 两处不一致。`docs/stream-lifecycle.md` 记录矩阵、注册表清单与「单消息一元 + 连接断开只能等 deadline/Shutdown」缺口） |
| V2-P16-O | P1 | 客户端响应池丢弃观测：`Transport.runPool` 读 `sub.Dropped`，与 `server.go` 的 `nextPoolDrop` 对称；计数变化即作废在飞调用并暴露日志/指标 | 注入丢弃用例；两端行为一致 | 已完成（`b259909`；`Transport.runPool` 读 `sub.Dropped`，与服务端共用 `nextPoolDrop` 与订阅建立代码。`TestTransportRunPoolAbortsCallsOnNewDropOnce` 钉住累计计数只触发一次，`TestTransportPoolDropKeepsAcceptingCalls` 钉住丢弃不关闭池、新调用仍可服务；`observability.md` §8 写明与 `DeadlineExceeded` 的区分及「安静的池不轮询」这一限制） |
| V2-P16-P | P1 | 生产部署规范 `docs/production-deployment.md`：Account/ACL、subject 前缀隔离、queue group 命名、`_INBOX`、`$SRV`、`max_payload`、`max_subscriptions`、`allow_responses`、重连、deadline 与幂等、滚动升级、日志禁 token、取消边界 | 可执行清单；与 `design.md` §12、`micro-adapter.md` §7 一致 | 已完成（`docs/production-deployment.md`：最小清单 + 宽松/收窄权限矩阵 + 失败模式表 + 尺寸与订阅公式 + 重连/滚动升级/日志/验收；与 `design.md` §12.2、`micro-adapter.md` §7 交叉链接） |
| V2-P16-Q | P2 | 一元调用阶段诊断：Created / Sent / Responded 只作为日志与指标字段；不改公开错误码，`DeadlineExceeded` 与 `Unavailable` 语义不变。**阶段上限只能是「已交给本地连接」**：`Send` 走 nats.go 缓冲写且不做逐调用 `Flush`，服务端是否收到无法得知，故字段不得命名或文档化为 `Published` | `StreamEnded` 或日志能区分「已交给连接但无响应」与「未发送」；两者现有错误码已分别是 `DeadlineExceeded` 与 `Unavailable` | 已完成：`StreamMetrics.UnaryStage`（`None`/`Created`/`Sent`/`Responded`，`String()` 给日志用）只在客户端单消息一元的 `StreamEnded` 有意义；`TestMetricsUnaryStage` 覆盖响应到达、已发送但无响应、创建后未发送三态，`TestUnaryStageString` 钉住标签。`design.md` §11 同步「没有 `Published`」。 |
| V2-P16-R | P2 | 两个本地可测的故障用例（不需要跨机器）：Client 与 Server 同时重连（现只有单侧：`TestCallsResumeAfterNATSRestart`）；慢消费者持续存在时另一个 Stream 的资源边界是否不受影响（现 `TestSendStallTimeout*` 只测单流） | 两个用例各有失败模式断言；跨机器的分区 / route 切换 / leaf / RTT 仍归 P16-H | 已完成（`TestInflightStreamSurvivesBothSidesReconnect`：双侧重连且保留在飞流，断言旧流继续、双端各一次 `StreamEnded`、订阅足迹不变；`TestSlowStreamDoesNotBlockAnotherStream`：慢流窗口持续占满时另一条服务端流正常完成，取消后阻塞的 `Send` 释放。`design.md` §8.4 与 `docs/stream-lifecycle.md` 同步「broker 重启不等于对端消失」） |
| V2-P16-S | P2 | 评审类文档不入库：把 `docs/v0.2-rfc-phase1-review.md` 移到仓库外归档（`_archive/v0.2-rfc-inputs`），`decisions.md` 里按行号 supersede 的引用改为描述性表述 | 仓库内不再有评审原文；不留死链；`docs/v0.2-gap-analysis.md` 因仍被当作当前证据引用而留在原地 | 已完成（2026-12-03；归档说明见仓库外 `README.md`） |
| V2-P16-T | P2 | 收包 header 零拷贝：`canonicalizeHeaders` 在键已全部规范时直接返回入参（nats.go 每条消息新建 Header 且不复用、不改写），不再为每帧/每调用复制一份只读 map | 键非规范或非规范重名仍走原路径并报 `Internal`；`TestCanonicalizeHeadersAliasesCanonicalInput`；`BenchmarkParseFrame` 448→48 B/op、3→1 allocs | 已完成（2026-12-03；`Unary` −18% 字节、`BidiPingPong` −23%，数字与理由见 `decisions.md`「收包 header 零拷贝」） |
| V2-P16-U | P2 | OpenTelemetry 接入：`docs/observability.md` 写接线与三个默认行为（`WithTrustRemote` 否则只 link、客户端流 client span 等 ctx 取消、`rpc.system.name` 非枚举值 + 不伪造 peer address）；`example/otel` 可直接运行并打印 span；用 `TransportInfo` 补 `nats.subject`/`queue_group`/`stream_id` | 四种流型都能出 span/指标；示例测试钉住「信任 → 同一 trace + 父子」与「默认 → 独立 trace + 1 个 link」；库本身仍不依赖 OTel | 已完成（2026-12-03；`otelconnect` v0.12.0，开销 93.4→97.3 µs/op） |
| V2-P16-V | P2 | 客户端热路径分配收尾：`Transport` 按 procedure 缓存 open subject（生成客户端的方法集固定，缓存有界），只缓存映射成功的结果，校验失败不落表 | 同一 procedure 第二次调用不再拼接 subject；新增 `TestTransportSubjectCache`；`BenchmarkUnary` 81→80 allocs | 已完成（2026-12-03；合并 `CallInfo` 与 `ClientInfo` 的分配收益过小且受上游类型约束，未做） |
| V2-P17 | P0 | 池化路由表边界与 token 生命周期审计：证明「网络输入不写入内部 map」、给每条路由一个确定的释放事件、把「handler 不返回 / 指标回调 panic」留下的条目变成可观测且可计算的边界（计划见 [pool-registry-audit.md](pool-registry-audit.md)） | 未知 token、撞键、指标回调 panic、忽略 ctx 的 handler 都不能悄悄留下条目；`Shutdown` 超时后的残留数可解释；A–K 的验收与变异逐条可执行 | 已完成（2026-12-04，ADR-031–035；A–K 全部落地，C7–C15 进默认门禁；默认规格 19/19 变异杀死、逃逸预算 0，夜间 6/6；跨机器/分区仍属 P16-H 的未验证边界） |

**建议顺序**：先 A/B 解除发布链路阻塞，再 C/D/E/F 补生产语义，最后 G/H。A 的模块路径与 F 的默认值需要用户裁决；C 的看门狗是否新增 API 也需要裁决。V2-P14-A 已按「备份裁决」取消，不在此表重复。

**2026-12-03 追加**：K/L/M/N/O/P/R 已完成（预览定位、soak 判据修复、取消负向用例、终止矩阵、客户端响应池丢弃观测、生产部署清单、两个本地故障用例）。M 是发布前唯一的 P0 安全项，已完成并顺带收紧跨服务取消的作用域；N 补齐四流型 × 五终止原因的矩阵，并修复一元中止不通知对端与对端取消记 `Unknown` 两处不一致；P 把 ACL、前缀、队列组、尺寸、重连与滚动升级收敛成可执行清单；R 补齐双侧重连保留在飞流、慢消费者与另一条流隔离两个用例。Q 是 P2 一元阶段诊断；S 是已完成的文档归档。T/U/V 是预览期内的分配与可观测性收尾。M…V 的取舍理由见 `decisions.md`「外部评审分诊（2026-12-03）」「终止矩阵的两处修正」与「收包 header 零拷贝」。

**与发布清单的关系**：A/B 曾是 `v1.0-release-checklist.md` §2 解除阻塞的前置条件，2026-12-10 随 1.0.0 一并解除；A 的 proxy 核对对应 §3，已在干净 `GOMODCACHE` 上实测通过；C/D/E/F 的结论回填在 §1 的证据列；G 完成前不认为「文档与实现一致」这一项真正通过。

### 19.7 1.0 后的分发路径优化（2026-12-03 登记）

不阻塞 1.0.0。单实例的分发吞吐目前由三处单 goroutine 决定：每服务订阅回调、每实例请求池 demux、每 `Transport` 响应池 demux。loopback 数据（24 并发一元约 7–8µs/op，bidi 单次往返约 85µs）没有证明它们已是瓶颈，因此预览期只登记方向，不改结构。机制、触发条件与候选方案见 `design.md` §8.6，裁决见 `decisions.md`「分发串行点登记」。

后续动作的约束：

- 先补一个能测到 demux 饱和的基准（多流并发 + CPU profile），再决定是否分片；没有前后对照就不做。
- 分片会把每实例订阅数乘以 N，必须与 `max_subscriptions` 预算一起验收，保持“订阅足迹与并发无关”。
- 任何方案不得破坏同流内顺序、取消路由与 `Dropped`→`DataLoss` 语义。

2026-12-11 的记录：第一条约束已落地。`BenchmarkBidiConcurrentStreams`（`transport_bench_test.go`）从 1 条流到 32 条流，聚合吞吐 11.7k → 82.5k `msgs/s` 仍随并发增长（64 条约 105k），16 条流时两个单 goroutine demux 合计约 2.1% CPU 样本，syscall 与进程内 broker 占大头；因此按 `design.md` §8.6 与 ADR-070 暂不分片，复评触发条件不变。基准只回答「有没有饱和点」，不设时间预算。

### 19.8 代码评审问题跟踪（V2-P18，2026-12-06）

来源：`code-review-external.md`、`code-review-self-implementation.md`、`code-review-self-crosscheck.md` 三份评审合并后的 P0/P1/P2。台账、锚点、测试与验收细则见 [code-review-tracker.md](code-review-tracker.md)；本节只登记批次与状态，避免两处口径分叉。

| 任务 ID | 优先级 | 内容 | 验收标准 | 状态 |
|---|---|---|---|---|
| V2-P18-A | P0 | 一次性语义与失败路径：`StreamEnded` 移出 `cleanupOnce.Do`；一元 `Send`/`abortWith` 单响应守卫；序号与发送计数改为发布成功后再提交 | 回调内 `Close()` 不死锁；`respInbox` 至多一条响应；编码/发布失败后重试不触发 `DataLoss`；新增 4 个变异全杀 | 已修 |
| V2-P18-B-1 | P0 | `Mount` 竞态（opts 不可变、先建池订阅、赋值加锁）；`subjectCount` 上限原子化；opening 取消立即还名额 | Mount 期间并发 open 跑 `-race`；并发 procedure ≤ 4096；`maxConcurrent=1` 连续取消不返回 `ResourceExhausted` | 已修 |
| V2-P18-B-2 | P1 | 新增 `WithMaxCallDuration` / `WithStreamIdleTimeout`（默认关闭）；keepalive 释放 peer 引用、改单调时间、ping 用 `TryLock` | 只发 ping 的流在 idle 超时内回收；时钟跳变不误杀；堆条目不长期持有流对象 | 已修 |
| V2-P18-C | P0 | 路由 token 与实例/micro 标识改 `crypto/rand.Text()`；micro `id` 与路由 token 不同源；同步 `protocol.md §2.1/§13.3`、`production-deployment.md §2.5`、`decisions.md`（ADR-036 + 威胁结论更正） | 同一前缀不再复现（旧 nuid 形状即失败）；协议 v1 不变；gate `token-random` + claim `C18` | 已修 |
| V2-P18-D | P0 | credit 记账后置到发布成功之后（独立帧与 piggyback 两条路径）；`window > 0` 时 ping 无条件携带累计 consumed；同步 `protocol.md §8.3/§9`、`design.md §7.4`、`decisions.md`（ADR-037） | 发布失败后 `lastCredited` 不推进、下一帧补带同一值；ping 在值已告知过时仍携带；真实网络丢帧未注入（如实标注）；gate `credit-no-loss` + claim `C19` | 已修 |
| V2-P18-E | P1 | `ready.reqInbox` 用本地前缀校验、timeout/window 上界、Metrics 回调 panic 隔离 + 日志/计数、一元成功路径 `validateInbox`、一元请求体置空、迟到帧拦截与终结帧失败 WARN、micro 回复结构过滤、fuzz 扩充 | 伪造前缀被拒；超界窗口/超时被拒；回调 panic 不崩进程且记日志；fuzz 无 crash；gate `input-bounds` + claim `C20` | 已修 |
| V2-P18-F | P2 | 评审状态头与稳定 ID、ADR（tag/版本/`Shutdown`/配额）、README 已知限制、发布清单已知问题、供应链文件 | 文档互链一致；ADR 与代码同批；陈旧注释 grep 为空；`Mount` 内存上界 WARN 有测试；Actions 固定 SHA、`SECURITY.md`/`dependabot.yml` 入库 | 已修（2026-12-08） |
| V2-P18-F2 | P1 | 延迟的 ping 不记已发（`errPingDeferred` + 短退避重排）、空闲进展只认前进的 `Connect-Consumed`、`WithMaxCallDuration` 覆盖一元、空闲终结帧失败 WARN + 计数、`Service.closed` 原子化 | 只接收的流仍能在对端 timeout 内发出 ping；重复 credit 不能续命 idle；无 `Connect-Timeout-Ms` 的一元按上限过期；gate `liveness-budget` + claim `C22`，3 个变异全杀 | 已修 |
| V2-P18-G | P2 | 1.0 后：锁分离与流控结构收敛、`context.AfterFunc`、header 分配、缓冲池化、测试依赖拆模块 | 每项有触发条件与登记；不阻塞 1.0 | `context.AfterFunc` 一行已落地（一元调用，机制改为 `wake` 通道，ADR-058）；`Dropped()`/`metricsInfo`/每帧 header 分配已按 profile 关闭（ADR-059/063），编码缓冲池化对帧流仍关闭、对一元调用已重开（ADR-060/069）；每调用构造分配已修（ADR-061）；入站队列已修（ADR-062）；每调用小字符串已修（ADR-064）；测试依赖拆模块已裁决：`example/` 拆出、`internal/natstest` 保留主模块（ADR-065）；测试文件不合并、重量级用例继续环境变量自跳过（ADR-066）；每调用常量 header、procedure 缓存与请求体内嵌已修（ADR-067）；每调用路由表的 `sync.Map` 开销已修（ADR-068） |
| V2-P18-G2 | P1 | 第二轮评审 N4–N7：响应元数据首帧后封口 + 累计预算；`end` trailer 键校验；注册失败先取消 ctx；协议错误日志字段截断 | 晚到元数据 → `Internal`；超预算 → `ResourceExhausted`；非法 trailer 键丢弃；`adopt` 失败后 ctx 已取消；1 MiB procedure 的日志行 ≤ 4 KiB；gate `metadata-bound`/`call-hygiene` + claim `C23`/`C24`，5 个变异全杀 | 已修（2026-12-08） |
| V2-P18-H | P2 | 状态机不变量测试（`invariants_test.go`）+ 第三方复杂度评审逐条裁决：只加测试、不改生产代码；8 条建议按「是否让 1.0 承诺失效」切分——`#3` 信封校验单一实现、`#4` 终止入口收敛排到 1.0 前，其余带硬触发排 1.0 后 | CI-1…CI-11、SI-1…SI-6 在 6 条客户端终止路径、24 轮四路并发终止、4 条服务端终止路径与逐次 `Receive` 采样中成立；gate `state-invariants` + claim `C25`，2 个变异全杀；计划见 `optimization-plan.md` | 不变量已做（2026-12-08）；`#3` 已做，`#4` 1.0 前，其余 1.0 后 |
| V2-P18-I | P1 | `#3` 信封校验单一实现：抽出 `parseRequestEncoding`/`parseTimeoutHeader`（`envelope.go`），一元与帧式共用 codec、content-encoding、accept 列表与 timeout 校验；不合并投递路径 | 同一 header map 在两条路径给出同一 `Code` 与文案（`TestEnvelopeValidationMatchesBothForms`，11 组）；重复标量 header → `Internal`，非法 timeout → `InvalidArgument`；`window`/`timeout` 上限与 wire 格式不变；并入 `protocol` 门禁，计数不变 | 已修（2026-12-08） |
| V2-P18-J | P1 | `#4` 客户端终止入口收敛：`terminateLocked` 统一置终止态、写 sticky 错误、快照并清空 pending；`Close`/`abort`/ctx 入口共用，尾部策略与 `handleEnd` peer 路径不动 | 不变量 CI-1…CI-11 用例不改断言仍全绿；`-race -count=3` 与 `FuzzProtocolValidation` 通过；`client_stream.go` 9 条变异锚点不变；计数保持 27/38/25 与 8/8/8 | 已修（2026-12-08） |
| V2-P18-K | P1 | 第三轮评审 N9：`sendWindow.recordConsumed` 增加上界，`Connect-Consumed > sent` 按 `DataLoss` 终止；两侧 `mergeConsumed` 返回错误并走各自终止路径；同步 `protocol.md §8.3/§14`、`README`、发布清单与 `decisions.md` | 伪造 credit 不能把发送窗口撑成负数，也不能在没有新发送时刷新服务端 idle；`DataLoss` 与 §8.3 对端违约口径一致；gate `credit-no-loss` + claim `C19`，新增变异 `credit-beyond-sent`，计数 27/39/25 与 8/8/8 | 已修（2026-12-08） |

**建议顺序**：A → B-1 → B-2 → C → D → E → F2 → F → G2 → H → `#3`（已完成）→ `#4`（已完成）→ `K`（已完成）；G 与 H 之外的其余结构项只登记、排到 1.0 后。A 未落地前不要滚动发布（`StreamEnded` 死锁与一元双发布都在终止路径上）。每批单独签名提交，提交后重跑默认与夜间两份证据，并按路径单独提交 `trustlab` 证据。

