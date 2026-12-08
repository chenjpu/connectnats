# connectnats 实现自查（代码级审查）

| 项目 | 内容 |
|---|---|
| 日期 | 2026-12-06 |
| 范围 | 核心实现文件（只读分析，未修改源码） |
| 方法 | 静态阅读 `transport.go`、`client_stream.go`、`server*.go`、`unary*.go`、`wire.go`、`flow.go`、`subject.go`、`keepalive.go` 等；本地执行 `go build ./...`、`go test -count=1 ./...`、`go vet ./...`、`go test -cover` |
| 关系 | 本文是第一轮自查；对外部评审 `code-review-external.md` 的逐条核验见 `code-review-self-crosscheck.md` |

> 生产代码中未发现 `TODO` / `FIXME` / `XXX` / `HACK`。本地验证结果：构建、测试、`vet` 全绿，根包语句覆盖率 88.8%。`gofmt -l .` 有大量输出是本机 `core.autocrlf=true` 导致的 CRLF checkout，不是源码格式问题。

> **状态头（2026-12-08）**：本文是 2026-12-06 对基线 `f7d3940` 的自查原文，除本状态头与下文 `SI-*` 编号外不改写；行号会随修复漂移，定位以符号名为准。`SI-*` 是本文条目的稳定 ID，与 [`code-review-tracker.md`](code-review-tracker.md) 的 `R-P*-*` 一一对应，修复状态以台账为准。

| 本文 ID | 台账 ID | 条目 | 状态 |
|---|---|---|---|
| SI-1 | R-P0-01 | `StreamEnded` 回调内 `Close()` 死锁 | 已修（P18-A） |
| SI-2 | R-P0-03 | 序号与发送窗口在失败前推进 | 已修（P18-A） |
| SI-3 | R-P0-02 | 一元 `abortWith` 与在途 `Send` 双发布 | 已修（P18-A） |
| SI-4 | R-P1-11 | `Transport.subjects` 上限竞态 | 已修（P18-B-1） |
| SI-5 | R-P1-12 | 一元成功路径未 `validateInbox` | 已修（P18-E） |
| SI-6 | R-P2-18 | `end` 后迟到帧未统一拦截 | 已修（P18-E） |
| SI-7 | R-P2-19 | 终结帧发布失败被静默吞掉 | 已修（P18-E/F2） |
| SI-8 | R-P2-20/21 | `WithReadBuffer` 文档与陈旧注释不一致 | 已修（P18-F） |

---

## 1. 核心文件职责与规模

| 文件 | 行数 | 职责 |
|---|---:|---|
| `transport.go` | 577 | `Transport` / `connect.Transport`：响应 inbox 池、demux、subject 缓存、并发槽、`Close`/`Shutdown`、一元与流式入口分流 |
| `client_stream.go` | 1319 | 客户端帧状态机：`open/ready/credit/msg/end/cancel/ping`、`Send`/`Receive`/`Close`、reader、keepalive、指标 |
| `server.go` | 522 | `Mount`/`Service`：方法订阅、取消订阅、请求 inbox 池、demux、`Shutdown` 与订阅计数 |
| `server_stream.go` | 963 | 服务端帧状态机：`run`/`ready`/`Receive`/`Send`/`finalize`/`abortWith` |
| `server_dispatch.go` | 221 | NATS 回调里的 `open` 校验、限流、路由注册、启动 `run`、`reject`、`finish` |
| `unary.go` / `unary_client.go` / `unary_server.go` | 88 / 512 / 734 | 单消息一元：码表、客户端、服务端与 `_cancel` 分派 |
| `wire.go` / `header.go` | 519 / 331 | 帧种类、`parseFrame`、`validateOpen/Ready/Msg`、header 读写与校验 |
| `flow.go` / `keepalive.go` / `subject.go` | 166 / 291 / 191 | 序号与 credit、共享保活、subject 映射与校验 |
| `stall.go` / `semaphore.go` | 76 / 53 | 发送停滞定时器、非阻塞并发名额 |
| `micro.go` / `micro_server.go` | 296 / 263 | `$SRV` 发现配置与应答 |
| `metrics.go` / `errors.go` / `status.go` / `compression.go` | 199 / 111 / 197 / 57 | 指标钩子、错误清洗、end-stream 编解码、压缩协商 |

---

## 2. 发现的问题（按严重度）

### SI-1 🔴 高：`StreamEnded` 回调中调用同一流的 `Close()` 会死锁

`Metrics` 文档明确承诺 “Calling Close or Send on the reporting stream is safe”（`metrics.go:128-130`；`docs/design.md:945`），但实现违反了该契约：

- 客户端 `StreamEnded` 在 `sync.Once.Do` **内部**调用：`client_stream.go:1167-1177` 的 `cleanup()`；一元同理 `unary_client.go:506-511`。
- 当流是被服务端 `end`、abort、ctx 或 `Transport.Close` 终止（`s.closed` 仍为 false）时，回调里调用 `Close()`（`client_stream.go:452-482`、`unary_client.go:448-466`）会再次进入同一个 `cleanupOnce.Do`。`sync.Once` 不可重入，永久死锁。
- 现有测试只覆盖 `CreditBlocked` 回调里调用 `Close`（`metrics_test.go:419-484`），未覆盖 `StreamEnded`。
- `Send` 在该场景安全（走 `writeBlockerLocked` 直接返回终止错误）；出问题的是 `Close`。

**建议**：把 `streamEnded` 移出 `cleanupOnce.Do`（例如 `Do` 之后用另一个 once 调用），保持“不持锁回调”的同时避免重入。

### SI-2 🟠 中：序号与发送窗口在“可能失败的步骤”之前被推进

- 服务端 `server_stream.go:601-615`：`sendSeq++`、`send.recordSent()` 先执行，随后 `encodeMetadata`（606）或 `publishLocked`（614）才可能失败。若用户设置了含 CR/LF/NUL 的响应 header，`encodeMetadata` 返回 `InvalidArgument`（`metadata.go:66-83`），帧从未上线但 seq=1 已消耗；handler 修正后重试发出 seq=2，对端 `seqGate.check`（`flow.go:155-165`）判为 `DataLoss`，且 `sent-consumed` 虚增可能让发送方永久等待不存在的 credit。
- 客户端 `client_stream.go:358-368` 同类：`sendSeq++`/`recordSent()` 在 `publishLocked` 之前，`ErrMaxPayload` 失败后重试会留下相同缺口。

**建议**：把计数推进移到所有可失败步骤之后、紧邻发布成功前；或失败时回滚计数并终止流。

### SI-3 🟠 中：一元 `Shutdown` abort 与在途 `Send` 可能双发布

`serverUnaryCall.Send` 在 mu 外执行 `PublishMsg`（`unary_server.go:402-408`），之后才上锁置 `c.sent = true`（409-412）。`abortWith`（449-462）可在该窗口内通过 `!c.sent` 检查，置 `aborted` 并发布 `Unavailable`（461）。同一 `respInbox` 出现两条消息，违反 `serverUnaryCall` 文件头“恰好一条响应”的约束。客户端 `deliver`（`unary_client.go:217-225`）只保留第一条，语义勉强收敛，但不变量已被破坏。`termination_priority_test.go:294-359` 只测 abort vs `finish`，未测 abort vs `Send`。

**建议**：发送前在 mu 内置“正在发送”标志；`abortWith` 见标志则跳过发布；或在 mu 内完成发布。

### SI-4 🟡 中低：`Transport.subjects` 上限存在并发竞态

`transport.go:367-374` 为 `Load() < 4096` → `LoadOrStore` → `Add(1)`：N 个并发调用不同 procedure 时都能通过检查，计数可超过 4096（`LoadOrStore` 只保证同一 key 不重复计数，不保证总量上限）。`transport.go:88-91` 注释却称 “never exceeds maxSubjectCache”。`transport_subject_cache_test.go:31-48` 是串行的。影响仅是缓存轻微超额，非功能错误。

### SI-5 🟡 中低：一元成功路径未做 `validateInbox`

`validateInbox`（`subject.go:132-164`）拒绝通配符、空白、`/`、空 token，是“服务端发布前校验 reply”的契约。`reject`（`server_dispatch.go:156-162`）与 `rejectUnary`（`unary_server.go:663-681`）都用了它；但 `dispatchUnary`（`unary_server.go:521-524`）只检查 `msg.Reply != ""`，`newServerUnaryCall` 只用 `streamIDFromResponseInbox`（51-76，不校验通配符/空白），随后 `writeStatus`（324）与 `Send`（402-406）直接向 `respInbox` 发布。库内约束不对称，nats.go 的 subject 校验会兜底一部分。

### SI-6 🟡 低：`end` 之后服务端入口未统一拦截迟到帧

`finalize`（`server_stream.go:798-820`）发布 `end`（`publishEndLocked` 在 831 置 `endSent`）后、调用 `cleanup()` 取消 ctx 之前，`readLoop`（279-296）仍可能处理一帧。`handleInbound`（316-364）顶部没有 `endSent`/`terminating` 检查；`handleInboundMsg`（390）只查 `terminating`，`frameCloseSend`（338-345）也只查 `terminating`。客户端侧有对偶的 `terminal` 检查。影响限于指标与预算，不会发第二条 `end`。

### SI-7 🟡 低：终结帧发布失败被静默吞掉

`server_stream.go:812-815` 的 `_ = flushHeadersLocked()` / `_ = publishEndLocked(...)`，`unary_server.go:300-302` 同样忽略 `writeStatus` 错误且不记日志。非连接类失败时调用方只能等超时且无日志线索。

### SI-8 文档/注释不一致（低）

- `README.md:84` 与 `connectnats.go:380-384` 称 `WithReadBuffer` “仅当 `WithWindow(0)` 时生效/否则忽略”，但 `poolQueueCapacity`（`transport.go:157-164`）无条件在 `readBuffer > 256` 时用它分配共享池队列，`NewTransport`/`Mount` 均按此分配。该选项实际影响池容量。
- 陈旧注释：`client_stream.go:800` “M6 adds the timer”、`server_stream.go:358` “M6's keepalive”，keepalive 已在 `keepalive.go` 落地。
- `docs/design.md:449` 仍写“reader 退订”，池化后 reader 只停止并清理路由，没有 per-stream 订阅。

---

## 3. 关键不变量落地证据

| 不变量 | 落地 | 证据 |
|---|---|---|
| 每方向单发布者 | 基本落地（帧路径） | 客户端发布点 `publishOpenLocked`/`publishLocked`/`publishRawLocked`/`publishCancel`/`sendCredit`/`sendKeepalivePing` 均在 `s.mu` 内；服务端 `sendReady`/`sendLocked`/`sendCredit`/`publishEndLocked`/`sendKeepalivePing` 同。例外见上文“一元双发布” |
| 注册先于 ready | ✅ | `server_dispatch.go:121-127` `register()` → `go stream.run()`；`server_stream.go:212-225` `run()` 首件事 `sendReady()`；客户端 `client_stream.go:223-246`、`unary_client.go:145-164` 先 `attach` |
| 终止顺序（end 后无 cancel、abort 后无 end、优雅终止先耗尽 pending） | ✅ | `client_stream.go:1000-1031` `peerEnded`；`publishCancel`（705）检查；`receiveOne`（544-580）先取 pending；`server_stream.go:786-820` `abortWith`/`finalize` 互斥 |
| credit 累计合并 | ✅ | `flow.go:45-51` / `113-117` 单调取最大值；`Connect-Consumed` 从任意帧合并（`client_stream.go:782-789`、`server_stream.go:327-334`）；搭车与独立 credit 不双计 |
| 序号检测 | ✅ | `flow.go:155-165` 严格递增；open 内嵌消息占 seq=1（`client_stream.go:656-660`、`server_stream.go:161-165`）；接收端校验（954 / 408） |
| 池化订阅 | ✅ | `transport.go:166-178`、`server.go:253-272` 各一条通配订阅；各自单 demux；`routes`/`poolRoutes` 为 `sync.Map`；`SubscriptionCount()` 只数自有订阅 |
| `StreamStarted`/`Ended` 一一对应 | ✅ | `client_stream.go:1167-1177`、`unary_client.go:506-511`、`server_dispatch.go:204-214` |

---

## 4. 测试覆盖与缺口

实现文件与主要测试文件基本一一对应：`transport.go` ↔ `transport_close_test.go`/`transport_subject_cache_test.go`/`concurrency_test.go`；`client_stream.go` ↔ `client_test.go`/`stream_test.go`/`bidi_test.go`/`flow_test.go`/`state_matrix_test.go`/`termination_matrix_test.go`；`server*.go` ↔ `server_test.go`/`shutdown_test.go`/`pool_test.go`/`acl_test.go`/`conformance_test.go`/`cluster_*_test.go`；`wire/header/status` ↔ `wire_test.go`/`wire_fuzz_test.go`/`header_test.go`/`status_test.go`；`keepalive` ↔ `keepalive_test.go`/`keepalive_integration_test.go`；`micro` ↔ `micro_test.go`/`micro_wire_test.go`。

**明显缺失的测试维度**：

1. `StreamEnded` 回调中调用同一流 `Close()` 的重入测试。
2. `subjectFor` 并发下的缓存上限断言。
3. 非法响应 metadata 导致 `encodeMetadata` 失败后下一次 `Send` 的 seq/credit 一致性。
4. `abortWith` 与在途 `serverUnaryCall.Send` 的竞态。
5. 服务端 `end` 之后、ctx 取消之前迟到帧的忽略/计数。
6. 一元成功响应路径对异常 `Reply` subject 的拒绝测试。

---

## 5. 结论

帧路径的核心不变量大多有明确代码位置与测试支撑，整体实现质量高。主要风险集中在 **`StreamEnded` 回调重入死锁**（文档承诺过的用法）与 **失败路径消耗序号/双发布** 三处；正常 happy path 不受影响。建议优先修复第 2 节前三项并补齐对应测试。
