# 流生命周期与终止矩阵

本文回答一个问题：**一次调用结束时，谁先知道、谁被通知、谁负责清理**。它把散落在 `design.md`、`protocol.md` §12/§13.3 与各测试文件里的终止规则收敛成一张表，并说明哪些不变量现在有测试、哪些仍是已声明的缺口。

范围是本地可观察的终止路径；对端正常完成（end frame、一元响应）不在矩阵里，由 `state_matrix_test.go` 与 `protocol.md` §12 的帧接受表覆盖。

## 1. 状态的归属

四层状态各自独立，不能互相替代：

| 层 | 持有者 | 终止的含义 |
|---|---|---|
| 应用 | `connect.ClientStream` / `ServerStream` | `Receive` 返回终止错误，或 `Send` 返回 `io.EOF` |
| 传输 | `clientStream` / `serverStream` / `unaryCall` / `serverUnaryCall` | `terminal`（客户端）或 `endSent`/`aborted`（服务端）置位，之后不再发布数据帧 |
| 注册表 | `Service.unaryLive`、`Service.streams`、`cancelRoutes`、`poolRoutes`、`Service.pendingCancels`（有界短期取消缓存）、`Transport.streams`、`Transport.routes` | 条目移除，`Shutdown`/`Close` 的等待条件满足；`pendingCancels` 在 `Shutdown`/`closePool` 清空 |
| 订阅 | `Service.poolSub`、每个服务的方法订阅与 `_cancel.>`、`Transport.poolSub` | 池不再接收消息；`SubscriptionCount()` 归零 |

客户端的终止原因是**本地优先**的：自己的 ctx 到期、传输关闭、池丢失，都会直接决定调用者看到的 code；之后到达的对端帧只被丢弃，不覆盖已记录的原因。服务端的终止原因是**先到先得**的：`endSent`/`aborted` 之后，重复的 end、cancel、deadline 都只保留第一次（`finalize` 的 `finishOnce`、`serverUnaryCall.abortWith` 的 `aborted`）。

`StreamStarted` 与 `StreamEnded` 一一对应：客户端流与一元客户端的 `streamEnded` 由 `cleanupOnce` 的唯一执行者在 `Do` 返回之后调用（避免回调内 `Close()` 重入 `sync.Once`）；服务端流在 `finish` 中、一元服务端在 `cleanupOnce.Do` 内调用；所以并发终止不会产生两条结束记录。`termination_matrix_test.go` 在 20 个格子里逐个断言这一点。

## 2. 本地终止矩阵

四种流型 × 五种本地终止原因。`client code` 是调用者与客户端 `StreamEnded` 共同看到的 code；`服务端 code` 是服务端 `StreamEnded` 的 code。

| 原因 | 谁触发 | client code | 对端是否被通知 | 服务端 code | handler 何时退出 |
|---|---|---|---|---|---|
| `deadline` | 调用方 ctx | `DeadlineExceeded` | 是（服务端自己也有同一个 deadline，客户端再补一条 best-effort cancel） | `DeadlineExceeded` 或 `Canceled` | 服务端 deadline 到期，或取消先到 |
| `cancel` | 调用方 `cancel()` | `Canceled` | 是（`_cancel` / `cancel` 帧；一元取消先于请求注册时由 `pendingCancels` 保留至注册，ADR-099） | `Canceled` | 立即 |
| `connection_close` | 调用方 `*nats.Conn` 关闭 | `Unavailable` | **否**（连接已断，没有通道） | `Unavailable`（`closePool` 自动中止；`Shutdown` 同样收尾） | 永久关闭时 `closePool` 取消 handler ctx；handler 需返回；短时断连仍看 deadline 或 `Service.Shutdown` |
| `service_shutdown` | `Service.Shutdown` | `Unavailable` | 是（每条在飞调用收到 end/状态） | `Unavailable` | 立即 |
| `transport_close` | `Transport.Close`/`Shutdown` | `Canceled` | 帧形态与一元形态都发布 cancel | `Canceled` | 立即（连接仍可用时） |

三点需要单独解释：

1. **`deadline` 的服务端 code 有两个合法值。** 客户端在本地 deadline 到期时发一条 best-effort cancel（服务端的 deadline 从收到请求才开始，略晚于客户端），因此服务端可能在自己的 deadline 到期时结束（`DeadlineExceeded`），也可能先收到取消（`Canceled`）。两者都不是错误，矩阵按集合断言，而不是把其中一个当 flake 掩盖。
2. **`transport_close` 的一元形态曾经不通知对端。** 帧形态在 `abort` 里发布 cancel；一元形态此前只在本地清理，handler 会一直跑到 deadline 或 `Shutdown`。现在 `unaryCall.abort` 与服务端 `abort` 一样发布同一条 best-effort cancel（`_cancel.<streamID>`），两端的终止行为因此一致。连接已断时这条发布会失败，属于 `connection_close` 一行。
3. **`opening` 阶段取消的宽限期。** `Close`/ctx/`Transport.Close`/`Shutdown` 在 `ready` 之前终止调用时，`stopInOpening` 立即释放并发槽，但后台保留响应池路由 `min(keepaliveInterval, 5s)`；阻塞中的 `Receive` 被唤醒后只返回本地终止错误，并委托同一入口，不能提前 `cleanup`（ADR-096）。宽限内到达的 `ready` 会触发 `cancel` 后清理，先收到 `end` 或到期也会清理。`Transport.Close`/成功的 `Shutdown` 在流排空后才释放池订阅并 flush，`Close` 最多等待一个宽限期，`Shutdown(ctx)` 受 ctx 约束（ADR-098）；连接/池丢失、池/队列失败、协议违规、keepalive 到期与 codec/compressor panic 仍立即清理。

## 3. 清理与注册表

一次调用结束必须让下列计数回到基线；矩阵在每个格子结束时（`Shutdown` + `Close` 之后）轮询到全零：

- 服务端：`unaryLive` 与 `cancelRoutes`（受 `mu` 保护的普通 map，ADR-068）、`len(streams)`、`poolRoutes`（`sync.Map`，测试内 `syncMapLen` 计数）；`pendingCancels` 是 TTL 5s、上限 1024 的有界短期取消缓存（ADR-099），按 `(service, streamID)` 记录未注册取消，命中后消费，`Shutdown`/`closePool` 清空；满表清理扫描每 `pendingCancelPruneInterval`（100ms）至多一次，窗口内新条目直接丢弃（ADR-106）。
- 客户端：`len(streams)`、`pending`（预留了并发槽但尚未 attach 的调用）、`routes`（受 `routesMu` 保护的普通 map，ADR-068）。
- 订阅：`Service.SubscriptionCount()` 与 `Transport.SubscriptionCount()` 为 0。

`cancelRoutes` 与 `routes` 用测试计数钩子 `Service.cancelRouteCount()` / `Transport.routeCount()` 断言释放；`poolRoutes` 仍是 `sync.Map`，矩阵用测试内的 `syncMapLen` 计数，不改变生产代码。`Transport.pending` 也纳入检查：它正是 `Close` 在 setup 与终止之间等待的对象。

本节只给「结束时必须归零」的断言；逐事件的删除点、分支与异常路径以 `pool-registry-audit.md` §2/§3 为准，两边不重复维护同一张矩阵。

## 4. 已知缺口

- **单消息一元 + 连接断开**：分两种情形。连接永久关闭（`poolGone`）时 `closePool` 与帧式流一样对每个一元调用执行 `abortWith(Unavailable)`，取消 handler ctx；handler 仍需尊重 ctx 并返回，否则按 handler 不返回的边界残留（ADR-092）。短时断连/重连中池订阅仍活，客户端发出的 `_cancel` 可能丢失，服务端没有每调用请求通道可感知，handler 会继续执行到它收到的 deadline、`WithMaxCallDuration` 或 `Service.Shutdown`；在此期间它可能已经产生副作用，而调用者看到的是 `Unavailable`。这与 `protocol.md` §13.3 的取消扇出取舍是同一件事，属于已声明行为。
- **安静的池不轮询**：两端只在池里还有消息到达时读取 `subscription.Dropped()`。丢弃之后如果再无消息，调用会等到自己的 deadline，而不是立即 `DataLoss`（`docs/observability.md` §8）。
- **keepalive 过期**：服务端认为对端已死时不发 end frame（对端大概率收不到），handler 由 `keepaliveExpired` 释放。客户端此时看到的是自己的 ctx 或连接状态，不是服务端的 code。该路径不在本矩阵内。**配置必须双侧对称**：一侧 `WithKeepalive(0,0)` 时，静默期间另一侧会按 timeout 判死健康流；协议没有保活能力位，运行期无法检测。
- **handler 不返回（无库内根治方案）**：所有通知路径只 `cancel()` 上下文，删除由 handler 返回触发。忽略 ctx 的 handler 会永久占 1 个并发名额与 1 条路由，累计到 `maxConcurrent` 后服务不可用；`Shutdown` 到期返回 ctx 错误，并记录 `msgShutdownResidue`（残留的 `streams`、`unary_calls`、`cancel_routes` 数）。Go 无法终止 goroutine，强删路由又会串话并让 goroutine 数失去上界，因此只能靠上界、观测与部署契约（`pool-registry-audit.md` §4.7）。
- **服务端 handler panic 与日志 Handler panic（清理已兜底）**：`serverStream.run()` 无条件 `defer s.cleanup()`（先于 `finish` 执行），`finalize` 正常路径仍通过 `cleanupOnce` 清理；`callServer()` 的 panic 恢复走 `logPanic`，而所有库内日志调用经 `logWarn`/`logError` 在 `slog.Handler` 边界 `recover`。自定义 Handler panic 时该条记录被丢弃，调用仍以固定 `Internal` / `"panic in server"` 结束，路由、keepalive、调用 ctx 与并发名额照常释放，不逃逸到 NATS 回调或流 goroutine（ADR-095）。
- **指标回调 panic（运行期已加固）**：运行期回调（`StreamStarted` / `StreamReady` / `StreamEnded` / `CreditBlocked`）的 panic 在回调边界由 `recoverCallback` 恢复，记录回调名、panic 值与栈并计数，调用继续（`metrics.go`、`panic.go`）。唯一例外是客户端构造期的 `StreamStarted`：`attach` 之后、`arm` 之前用户 hook panic 时，构造函数释放条目与名额、补一次 `StreamEnded`，再把 panic 原样抛给调用方，`Close()` 不会因此阻塞（`pool-registry-audit.md` 任务 I，证据 C12）。
- **客户端 codec/compressor panic（hook 边界清理后重抛）**：帧式调用在无锁的 `encode` / `decodeMessage` / `unmarshalMessage` 边界、一元调用在 `encode` / `decodeResponse` 边界用 `recoverClientPanic`（`panic.go`）兜住用户 hook 的 panic。库先把调用置为 `Internal` 终态、唤醒等待者、按需发布 cancel 并执行 `cleanup`，再把原 panic 值原样重抛，不吞掉调用方的 bug；这不是协议违规，不计入 `ProtocolErrors`，也不从 panic 路径写日志。调用方 recover 后无需再靠 `Close` 释放资源。边界只覆盖库自己调用用户 hook 的栈帧；调用方业务代码或 client interceptor 自身的 panic 仍由调用方的 `defer Close` / `defer cancel` 负责。若流已 clean end、`readLoop` 已提前 `cleanup` 后才在 `Receive` 解码排队消息时 panic，资源已经释放，`StreamEnded` 保持 clean end 的上报，panic 仍原样抛出。客户端流（`StreamTypeClient`）上，这种解码 panic 同时记入粘性 `singleErr`，后续 `Receive` 返回同一个 `Internal` 错误而不是因 `cardinalityDone` 退化成 `io.EOF`（ADR-025）。
- **一元调用放弃后的 ctx 清理（ADR-091）**：一元客户端构造成功后对带 `Done()` 的调用方 ctx 注册 `context.AfterFunc`，仍不派生 context、等待期间无 goroutine。ctx 结束时若响应尚未交付（`received == false`），回调置终态、唤醒等待中的 `Receive`、在已发送时发布 `_cancel.<streamID>` 并执行 `cleanup`，路由与并发名额自动释放；若响应已经交付，`received` 优先，回调不清理，仍由 `Receive`/`Close` 收尾。`ctx.Done()==nil` 的 `Background`/`TODO` 不注册，调用方既不 `Receive` 也不 `Close` 时仍占到 `Transport.Close`。`Send` 在途的取消由发布后的重查补发（ADR-074），不会先于请求上线。
- **一元无 keepalive（有方案；严格 deadline 已实现，默认关闭）**：流式有 90 s 帧静默上界，一元没有可往返的帧；响应丢失时只能等 ctx 或连接关闭。方案一是 opt-in 的严格 deadline 检查（`WithUnaryDeadlineRequired()`，ADR-035，默认关闭），方案二是给一元加保活，属于协议不兼容变更，按 v2.x 处理。
- **broker 重启不等于对端消失**：只有 broker 重启、两端进程与流状态都在且没有序号缺口时，旧流可以继续；对端进程或订阅消失才走 keepalive 超时（`design.md` §8.4）。
- **对端正常结束**：clean end、错误 end、一元零响应等由 `state_matrix_test.go` 与 conformance 用例覆盖；本文不重复。

## 5. 测试地图

| 规则 | 用例 |
|---|---|
| 20 格终止矩阵、双端 `StreamStarted/Ended` 各一次、注册表归零 | `TestTerminationMatrix`（`termination_matrix_test.go`） |
| 多原因并发终止（cancel、Shutdown、Transport.Close、连接关闭、deadline 对撞） | `TestConcurrentTerminationCausesStress`（`termination_stress_test.go`） |
| 大量短一元调用的资源回收、并发流的窗口上界与 goroutine/堆上界 | `TestShortUnaryBurstRetiresResources`（`unary_goroutine_test.go`）、`TestConcurrentStreamsBoundWindowGoroutinesAndRetire`（`stream_scale_test.go`） |
| 帧接受表、迟到帧不可见 | `state_matrix_test.go`、`TestClientLateFrameAfterEndInvisible`、`TestServerFramesAfterCancelInvisible` |
| 取消的负向边界与跨服务作用域 | `cancel_negative_test.go` |
| 连接关闭 / 池关闭 / `Transport.Close` 的在飞调用 | `client_test.go`、`pool_test.go`、`transport_close_test.go` |
| `opening` 阶段取消：阻塞 `Receive`、延迟 `ready`、并发槽、宽限期到期与立即 abort | `TestOpeningCancelWithBlockedReceiveKeepsGracePeriod`、`TestOpeningCloseWithBlockedReceiveKeepsRouteUntilGraceExpires`、`TestOpeningAbortReleasesRouteImmediately`（`opening_grace_test.go`）、`TestOpeningCancelReleasesSlot`（`opening_slot_test.go`） |
| 终态后迟到 `ready`/`headers` 不写 `CallInfo` 元数据 | `TestClientLateMetadataAfterTerminalIsInvisible`（`terminal_metadata_test.go`） |
| `Transport.Close`/`Shutdown` 在 opening 阶段保留宽限期并在排空后释放池 | `TestTransportStopDuringOpeningKeepsGraceAndCancelsServer`、`TestTransportCloseWaitsForOpeningGraceWithoutReady`（`transport_opening_grace_test.go`） |
| 共享池丢弃的多调用/多流爆炸半径、新调用继续服务与跨 Transport/Service 隔离 | `TestTransportPoolDropEndsEveryInflightCall`、`TestTransportPoolDropIsIsolatedToTransport`、`TestServicePoolDropEndsEveryInflightFrameStream`、`TestServicePoolDropIsIsolatedToService`、`TestServiceRunPoolAbortsCallsOnNewDrop`（`runPool` 读取 `Dropped` 的接线） |
| 服务端一元随连接关闭取消、与 `Shutdown` 竞态、忽略 ctx 的残留 | `unary_server_disconnect_test.go`（ADR-092） |
| 服务端 `Shutdown` 的等待与并发调用者 | `shutdown_test.go` |
| deadline 的 end frame 与 handler 取消 | `deadline_test.go` |
| broker 重启时单侧消失 / 双侧重连的在飞流 | `TestStreamFailsAfterNATSRestart`、`TestCallsResumeAfterNATSRestart`、`TestInflightStreamSurvivesBothSidesReconnect` |
| 慢消费者与另一条流互不影响 | `TestSlowStreamDoesNotBlockAnotherStream` |
| 指标只结束一次、终止 code 正确 | `metrics_test.go`、`metrics_failure_test.go` |
| 服务端 handler panic、日志 Handler panic 与清理兜底 | `TestServerPanicIsInternal`（`server_test.go`）、`server_panic_test.go`（ADR-095） |
