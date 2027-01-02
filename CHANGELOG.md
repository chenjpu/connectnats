# Changelog

本项目的显著变更记录在此文件中。格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循 [Semantic Versioning](https://semver.org/lang/zh-CN/)。

## [1.1.2] - 2027-01-02

> **1.1.2（已发布，2027-01-02）**：兼容补丁，线协议 v1、Go API 签名、选项默认值与指标定义不变；修复满表 `pendingCancels` 的清理扫描锁占用放大（N16，ADR-106），补齐 `onDeadline` 非 deadline 取消覆盖，并在兼容性说明中点名 ADR-104 的 JSON 零长度请求体行为。`tools/v1.0.0` 保持不变，不新增 tools tag。

### 兼容性说明

- **JSON 零长度请求体改为 `InvalidArgument`（ADR-104，使用方可观察）**：服务端一元 `Receive` 与帧式 `unmarshalMessage` 现在始终调用 `codec.UnmarshalRead`，不再因 `len(data) == 0` 跳过 codec。使用 `Connect-Codec: json` 且正文为零长度的请求此前可能被交给 handler 当作零值消息处理，现在 JSON codec 拒绝空输入并返回 `InvalidArgument`；自定义拒绝空输入的 codec 同样会失败。proto 零值空消息继续成功；需要发送 JSON 请求时应在正文提供该消息类型的合法 JSON 载荷。不改线协议、Go API、选项默认值或指标。

### 修复

- **满表 `pendingCancels` 的清理扫描限频（N16）**：一元取消的待处理表达到 1024 条后，原实现每次未匹配取消都在持有 `s.mu` 时遍历整表清理过期项，并发的注册/注销/完成也被同一把锁拖住。现在满表扫描每 `pendingCancelPruneInterval`（100ms）至多执行一次；窗口内新到的未匹配取消直接丢弃（与真实满表时的既有退化一致），首次满表仍立即扫描过期项。TTL 5s、上限 1024、`Shutdown`/`closePool` 清空与路由命中路径不变；不改线协议、Go API、默认值或指标。

### 证据

- 新增 `TestPendingCancelFullTableThrottlesPruneScans`（`unary_cancel_pending_test.go`）：满表首次未命中后 100ms 窗口内不再扫描整表、窗口内新取消被丢弃，窗口结束后扫描过期项并接纳新条目。
- 新增 `TestUnaryOnDeadlineIgnoresNonDeadlineCancel`（`unary_deadline_send_test.go`）：`WithMaxCallDuration` 的 `onDeadline` 在 ctx 因 peer cancel 而非 deadline 结束时直接返回，不发布 deadline 终态；补齐该分支覆盖。

## [1.1.1] - 2026-12-31

> **1.1.1（已发布，2026-12-31）**：兼容补丁，线协议 v1、Go API 签名、选项默认值与指标定义不变；修复 F-001～F-009 及 opening/transport 相关边界共 10 项问题，并补齐对应回归测试。`tools/v1.0.0` 保持不变，不新增 tools tag。

### 修复

- **一元错误响应正文的 end-stream 元数据与校验不再被忽略（ADR-105）**：`unaryCall.decodeResponse` 的错误分支此前丢弃 `decodeEndStream` 返回的 `metadata` 并忽略其解码错误，导致按 §7 在错误正文携带 trailer 的对端调用方读到空 `ResponseTrailer`，正文 metadata 含 CR/LF/NUL 的异常对端被 header 状态掩盖而非报 `InvalidArgument`。现在正文 trailer 写入 `CallInfo.ResponseTrailer()`，正文损坏或 trailer 值非法直接返回解码错误，与帧式路径一致；不改线协议、Go API、选项默认值或指标。新增 `TestUnaryErrorBodyMetadataIsDecoded`、`TestUnaryErrorBodyBadMetadataIsInvalidArgument`。
- **服务端请求解码不再跳过零长度 payload 的 codec 校验（ADR-104）**：`serverUnaryCall.Receive` 与 `serverStream.unmarshalMessage` 此前只在 `len(data) > 0` 时调用 `codec.UnmarshalRead`，导致 `Connect-Codec: json` 加空正文的异常请求跳过 JSON codec 校验，handler 收到零值消息甚至成功响应（帧式空 `msg` 载荷同样）。两条服务端路径现在始终调用 codec；proto 零值空消息继续成功，JSON 空载荷与拒绝空输入的自定义 codec 返回 `InvalidArgument`。不改线协议、Go API、选项默认值或指标。新增 `TestUnaryEmptyJSONRequestIsInvalidArgument`、`TestStreamEmptyJSONMessageIsInvalidArgument`。
- **一元错误响应也解码 `Connect-Res-*` 到 `CallInfo.ResponseHeader`（ADR-103）**：服务端错误状态的唯一响应消息原本已携带 handler 的 `Connect-Res-*`，客户端 `decodeResponse` 的错误分支却只解码 `Connect-Trailer-*`，调用方在 handler 返回错误时读到空的 `ResponseHeader`。错误分支现在与成功路径一样调用 `decodeMetadata`，`ResponseHeader` 与 `ResponseTrailer` 都完整交付；不改线协议、Go API、选项默认值或指标。新增 `TestUnaryErrorResponseMetadata`。
- **一元 `WithMaxCallDuration` 到期后拒绝迟到响应并主动发布 `deadline_exceeded`（ADR-102）**：`serverUnaryCall.run` 在启用 `WithMaxCallDuration` 时用 `context.AfterFunc` 监听服务端 deadline，到期经既有 `abortWith` 发布 `CodeDeadlineExceeded` 并取消 handler；`Send` 在发布前检查 `ctx.Err()` 的 deadline 并拒绝迟到成功响应；handler 在 ctx 过期后返回 nil 不再被误报为 `Unimplemented`。默认 `WithMaxCallDuration(0)` 热路径不新增分配，不改线协议、Go API、选项默认值或指标。
- **自定义 codec 名称与压缩器保留名 `identity` 的构造期校验（ADR-101）**：`WithCodecs` 的名称必须是非空 HTTP token，空串/空格/逗号/CR/LF 在 `newOptions` 阶段拒绝，避免 `nats.go` 清洗 header 后服务端看到不同名称导致每次调用 `Unimplemented`；`WithCompressors` 拒绝名为 `identity` 的压缩器，避免默认 identity 编码被自定义压缩器劫持、帧式调用因 `Connect-Compressed: 1` + identity 被 `Internal` 拒绝而一元路径静默工作。错误信息指出具体 codec/compressor 序号与名称；不改线协议、Go API 签名、选项默认值或指标。
- **已结束 context 的帧式调用不再发布 `open`（ADR-100）**：`clientStream.publishOpenLocked` 在发布前检查 `s.ctx.Err()`，使已取消或已过期的 `Send`/`SendHeaders`/`CloseSend`/`Receive` 直接返回 `Canceled`/`DeadlineExceeded`，不再因 `watchContext` 异步竞态把 `open` 发到 NATS、启动服务端 handler 或产生远程副作用。一元路径原有的 `sendBlockerLocked` 检查不变；不改线协议、Go API、选项默认值或指标。
- **`opening` 阶段取消时阻塞 `Receive` 保留宽限期路由（ADR-096）**：`receiveOne` 看到本地终止态时不再无条件 `cleanup`；`opened && !ready && !peerEnded` 时委托 `stopInOpening` 保留响应池路由至 `min(keepaliveInterval, 5s)` 宽限期结束，同时立即释放并发槽并让 `Receive` 返回本地终止错误。延迟到达的 `ready` 会正常处理：上报 `StreamReady`、向 `reqInbox` 发布 `cancel` 并结束服务端 handler，不再等默认 90s keepalive 超时占用并发名额；`peerEnded`、`ready` 之后、`abort`/`abortPanic`（传输关闭、池/队列失败、协议违规、codec panic）仍立即清理，`Transport.Close` 不等待宽限期。不改线协议、Go API、选项默认值或指标。
- **终态后迟到帧不再改写 `CallInfo` 响应元数据（ADR-097）**：`handleReady` 在锁内先记录 `canceled := s.terminal`，已取消调用仍完成握手、发布 `cancel` 与清理，但不再写 `ResponseHeader`/`Codec`/`ResponseEncoding`/`ClientInfo.RequestSubject`；`handleHeaders` 在持锁后先检查 `s.terminal`，终态后的 `headers` 帧直接丢弃，不再合并元数据或 `abort`。修复 `go run -race` 下调用方读取 `CallInfo.ResponseHeader()` 与 reader 处理迟到帧的 data race；不改线协议、Go API、选项默认值或指标。
- **`opening` 阶段 `Transport.Close`/`Shutdown` 保留宽限期并在排空后释放池（ADR-098）**：新增可选内部接口 `clientCallCloser`，`clientStream.closeByTransport` 与 `abort` 共用终止实现；opening 流走 `stopInOpening` 保留 §10.5 宽限期，已 ready/未 open 流仍立即取消清理。`Transport.beginClose` 不再立即 `stopPool()`，而由 `stopPoolAfterDrain` 在 `drained` 后释放池订阅；`Close` 等待 `drained` + `poolDone` 后 flush，`Shutdown` 成功排空后再 flush 一次。连接/池丢失、池丢帧、keepalive、协议违规与 codec panic 仍立即清理，属于连接丢失边界；不改线协议、Go API、选项默认值或指标。
- **一元取消广播在请求注册前短暂保留（ADR-099）**：客户端 `Send` 后立即取消（含 `Transport.Close`/`Shutdown` 的 best-effort 取消）时，请求与 `_cancel.<streamID>` 广播在服务端由不同订阅 goroutine 并发分发；取消可能先于 `registerUnary` 命中而按未知 ID 丢弃，导致 handler 与并发槽滞留到 deadline/`Shutdown`。`Service` 新增按 `(service, streamID)` 的 `pendingCancels`（TTL 5s、上限 1024，`Shutdown`/`closePool` 清空），`registerUnary` 在锁内消费并在启动 handler 前 `cancelFromPeer()`；跨服务取消与已完成调用使用新随机 ID 的重放语义不变。不改线协议格式、Go API、选项默认值或指标。

### 证据

- 新增 `opening_grace_test.go`：`TestOpeningCancelWithBlockedReceiveKeepsGracePeriod`（代理延迟在途 `ready`，覆盖 ctx 取消与 `Close()`）、`TestOpeningCloseWithBlockedReceiveKeepsRouteUntilGraceExpires`（单并发槽、宽限期到期清理）、`TestOpeningAbortReleasesRouteImmediately`（内部 `abort` 立即清理）。
- 新增 `terminal_metadata_test.go`：`TestClientLateMetadataAfterTerminalIsInvisible`（终态后迟到 `ready`/`headers` 不写 `ResponseHeader`）。
- 新增 `transport_opening_grace_test.go`：`TestTransportStopDuringOpeningKeepsGraceAndCancelsServer`（`Close`/`Shutdown` 保留在途 `ready` 并取消服务端）、`TestTransportCloseWaitsForOpeningGraceWithoutReady`（无 `ready` 时等待宽限期并释放路由/池）。
- 新增 `unary_cancel_pending_test.go`：`TestImmediateUnaryCancelDoesNotLeakHandler`（`Send` 后立即取消循环 200 次，断言 handler 收到 `context.Canceled` 且 `cancelRouteCount()` 归零）、`TestPendingUnaryCancelCancelsLateRegistration`（先到取消在请求注册时生效）、`TestPendingCancelTableIsBoundedAndExpires`（TTL/上限/清理）。
- 新增 `precancel_test.go`：`TestPrecanceledContextDoesNotPublishFrameOpen`（持有 `clientStream.mu` 控制 `watchContext` 时序，覆盖 `canceled` 与 `deadline exceeded`，断言不发布 `open`、服务端 handler 未启动且路由释放）。
- 新增 `encoding_validation_test.go`：`TestEncodingOptionNamesAreValidated`（表驱动覆盖非法 codec 名称与保留名 `identity` 压缩器，断言 `newOptions`/`Mount`/`NewTransport` 均在构造期拒绝）。
- 新增 `unary_deadline_send_test.go`：`TestUnaryMaxCallDurationRejectsLateSend`（handler 阻塞超过服务端上限后迟到 `Send` 被拒，调用方在上限处收到 `DeadlineExceeded`）、`TestUnaryMaxCallDurationSilentHandlerReturn`（handler 等 ctx 结束后返回 nil 仍报 `DeadlineExceeded`）。

## [1.1.0] - 2026-12-25

> **1.1.0（已发布，2026-12-25）**：兼容次版本，线协议 v1、既有 Go API 与选项默认值不变，唯一公开 API 变化是新增 `StreamMetrics.PublishFailures`，按 SemVer 为次版本。升级前请先读「兼容性说明」：两处使用方可观察的语义变化（ADR-091 一元调用在调用方 ctx 结束时自动清理本地资源；ADR-092 连接永久关闭时服务端取消仍在运行的一元 handler ctx）与 Go 版本安全建议都在该节最前面。`tools/v1.0.0` 保持不变，不新增 tools tag。

### 兼容性说明

- **一元调用在调用方 ctx 结束时自动清理（ADR-091，使用方可观察）**：`newUnaryCall` 对带 `Done()` 的调用方 ctx 注册 `context.AfterFunc`。ctx 结束时若响应尚未交付，库置终态、唤醒 `Receive`、在需要时发布取消并释放路由与并发名额；已经交付的响应（`received`）优先，仍由 `Receive`/`Close` 收尾。`context.Background()`/`TODO()` 等 `Done()==nil` 的 ctx 不注册，预算不变；带 deadline/可取消 ctx 的调用承担固定分配成本：`BenchmarkUnaryDeadline`（每次 `context.WithTimeout`）预算 65 allocs / 5,976 B，对比 `BenchmarkUnary`（`context.Background()`）的 50 allocs / 4,920 B（差值为含上下文与定时器在内的整体成本；ADR-091 单独量到的 watcher 登记成本为 +3 allocs / 约 +142 B）。不派生 context，不改 Go API、线协议、选项默认值或指标。
- **连接永久关闭时服务端一元调用自动收尾（ADR-092，使用方可观察）**：`Service.closePool` 在请求池订阅消失时对在飞一元调用执行 `abortWith(Unavailable)`，仍在运行的一元 handler 会收到 ctx 取消；返回后释放 `cancelRoutes`/`unaryLive`/并发槽并上报 `StreamEnded`。短时断连/重连不触发该路径，仍由客户端 deadline、`WithMaxCallDuration`、handler 返回或 `Service.Shutdown` 兜底；客户端是否收到错误仍取决于客户端自己的连接/ctx。不新增 API、线协议或默认值。
- **Go 版本声明与安全建议**：根与 `example/` 的 `go` 行声明最低 `go 1.27.0`（依赖要求），开发、CI 与证据通过 `toolchain go1.27.5` 固定使用 1.27.5；下游可用 1.27.0–1.27.4 编译，但这些补丁带标准库漏洞 GO-2026-7037/7038/7039/7049/7051/7052，`govulncheck` 会判失败，**强烈建议下游使用 Go 1.27.5+**。`tools/` 的 `go` 行为 `1.26.0`。
- **依赖升级**：`connectrpc.com/connect/v2` 2.1.0 → 2.2.0、`github.com/nats-io/nats-server/v2` 2.15.3 → 2.15.4，并随之更新 `nats-io/nkeys` 0.4.18 → 0.5.1、`nats-io/jwt/v2` 2.8.3 → 2.9.1、`klauspost/compress` 1.20.5 → 1.21.0、`golang.org/x/crypto` 0.60.0 → 0.61.0、`golang.org/x/sys` 0.50.0 → 0.51.0（`example/` 另新增间接依赖 `github.com/coder/websocket v1.8.15`）。这些依赖要求 `go 1.27.0`，因此根与 `example/` 的 `go` 行取 1.27.0；不改线协议、Go API 与选项默认值。
- **Go 版本下限拆分（ADR-087）**：根、`example/`、`tools/` 三个 `go.mod` 由 `go 1.27.5` 改为 `go` 行 + `toolchain go1.27.5`：根与 `example/` 为 `go 1.27.0`（依赖要求），`tools/` 为 `go 1.26.0`（按 n-1 规范取当前最新稳定次版本的前一个次版本；Go 1.28 发布且依赖允许后升到 1.27.0）。`go` 行只声明最低支持版本，不写补丁号；开发、CI 与证据仍由 `toolchain` 固定使用 1.27.5。标准库安全修复改为通过 `toolchain`、文档与 `govulncheck` 门禁提示或保证，不再用 `go` 行强制下游补丁版本；1.27.0–1.27.4 带 GO-2026-7037/7038/7039/7049/7051/7052，强烈建议下游使用 1.27.5+。不改 1.0.3 已发布内容；`tools/v1.0.0` 不动。

### 新增

- `StreamMetrics.PublishFailures`：服务端调用结束时（仅 `StreamEnded`）报告失败的终态发布尝试次数（不是失败的帧）：帧流统计 `headers`/`end` 控制帧，单消息一元统计唯一 `status` 响应；一次发布尝试（含单次 `ErrMaxPayload` 降级重试后仍失败）只计 1。同一 `end` 帧在 `abortWith`/`timeout`/`keepaliveIdleExpired` 中发布失败后由 `finalize` 重试，再次失败会再计 1，因此帧流单次调用最多 3（`headers` 1 + `end` 2），一元最多 1；`StreamStarted` 与客户端回调恒为 0，经 `saturateInt` 饱和。不新增回调，不改 wire 或选项默认值。`duplicateResponses` 与 `lateFrames` 仍不暴露。

### 修复

- **服务端 handler panic 与日志 Handler panic 清理兜底（ADR-095）**：`serverStream.run()` 增加无条件 `defer s.cleanup()`（先于 `finish` 执行），异常退出也会删除池路由、注销 keepalive、取消调用 ctx，再由 `finish` 移除活跃流并释放并发名额；`log.go` 新增 `logWarn`/`logError`，在 `logger.Warn/Error` 边界 `recover` 自定义 `slog.Handler` 的 panic 并丢弃该条记录，全部库内日志调用统一改走这两个 helper。日志 Handler panic 时调用仍以固定 `Internal` / `panic in server` 结束，不再逃逸到 NATS 回调或流 goroutine 终止进程；覆盖四类 StreamType 与 Warn/Error helper。不改线协议、Go API、选项默认值或指标。
- **一元调用放弃后随 ctx 结束自动清理（ADR-091）**：`newUnaryCall` 对带 `Done()` 的调用方 ctx 注册 `context.AfterFunc`；ctx 结束时若响应尚未交付，置终态、唤醒 `Receive`、按需发布取消并释放路由与并发名额；已交付响应（`received`）优先，仍由 `Receive`/`Close` 收尾。`Background`/`TODO` 等 `Done()==nil` 不注册，预算不变；可取消 ctx 的测量为 55 allocs/op、约 5062 B（+3 allocs、约 +142 B）。不派生 context，不改 Go API、线协议、选项默认值或指标。
- **服务端一元调用在连接永久关闭时自动收尾（ADR-092）**：`Service.closePool` 在请求池订阅消失时在同一临界区快照帧式流与全部一元调用，并分别 `abortWith(Unavailable)`；一元 handler ctx 随之取消，返回后释放 `cancelRoutes`/`unaryLive`/并发槽，不再只依赖 `Service.Shutdown` 兜底。`Shutdown` 已开始时由它统一中止，`registerUnary` 拒绝 `poolClosed` 后的注册，`Service.SubscriptionCount()` 在 `poolGone` 后归零。短时断连/重连中不触发该路径，仍由 keepalive、deadline、`WithMaxCallDuration` 与 `Shutdown` 兜底；不新增 API、线协议或默认值。
- **异常终止标准用法说明与 `Mount` 启动 WARN（ADR-093）**：`docs/production-deployment.md` §8.1 集中写明客户端/服务端/NATS server 异常终止时的标准配置与残余边界（一元 deadline、`WithUnaryDeadlineRequired`、`WithMaxCallDuration`/`WithStreamIdleTimeout`、keepalive、有界重连与 `Shutdown` 重建、指标观测；忽略 ctx 的 handler 仍只能靠进程重启）；`Mount` 在两项服务端调用上界均未设置且启用 `WithLogger` 时记录 `connectnats: calls have no service-side duration bound` WARN，只提醒不拒绝、不改默认值。
- **关停窗口无回复请求不再误报 WARN（N12）**：`Service.rejectClosed` 对 `msg.Reply == ""` 的请求直接静默丢弃，不再因无法回复而写 `msgDroppedStatus`/`msgDroppedEnd` WARN，与正常路径的 `dispatchUnary` 一致；带回复 inbox 的请求仍返回 `Unavailable`。
- **一元 `Receive` 提前返回也释放请求体（N13）**：`serverUnaryCall.Receive` 在调用已被中止或对端已取消的提前返回分支清空 `request` 与内嵌 `requestData`，handler 未读取的请求载荷不再随调用保留。
- **发布失败计数与 `StreamEnded` 对齐**：帧流的 `timeout`/`abortWith`/`keepaliveIdleExpired` 在持有流锁时、唤醒 handler 前计数，`finalize` 在清理前计数；一元 `abortWith` 在取消 handler 前设置完成信号，`cleanup` 上报 `StreamEnded` 前等待状态发布结束，避免新字段偶发为 0。`abortWith` 仍在锁外发布，未新增锁内网络 I/O。
- **终态守卫与一元失败日志解耦（ADR-089）**：帧流 `finalize` 在锁内先计入 `headers`/`end` 失败再置 `finished`，`timeout`/`abortWith`/`keepaliveIdleExpired`/`keepaliveExpired`/`terminate`/`peerCanceled` 与 `late()` 都检查 `finished`，`metricsEndInfo` 在锁内读取 `publishFailures`，终态决定后迟到的终止路径不再重发 `end` 或追加计数；一元 `abortWith` 在状态发布尝试计数后立即关闭 `statusPublishDone` 再写失败 WARN，`cleanup` 不再等待日志落盘，慢日志 handler 不会拖住注销、并发名额释放与 `StreamEnded`。
- **CI `vuln` job 固定用 Go 1.27.5 扫描（ADR-088）**：此前 `vuln` job 顶层 `actions/setup-go` 导出 `GOTOOLCHAIN=local`，导致 `govulncheck-action` 内嵌的 `setup-go` v6.2.0 忽略 `toolchain` 行、按 `go` 行实际使用 go1.27.0（根）扫描，CI 报告 17 个修复于 1.27.2–1.27.5 的标准库漏洞。现移除顶层 `setup-go`，三次 `govulncheck-action` 均显式 `go-version-input: '1.27.5'`，扫描统一使用 1.27.5；三个 `go.mod` 的 `go` 行与 `toolchain` 行不变。
- **跨平台测试与 32 位编译门禁（ADR-090）**：`TestMountWarnsAboutUnboundedMemoryBudget` 的字节预算由 `2 << 30` 改为 `1 << 30`（1 GiB 在 32 位 `int` 内），修复 `GOARCH=386` 下测试包编译溢出；CI `build` job 新增 `CGO_ENABLED=0 GOARCH=386 go vet .`，只编译包与测试不执行。`TestKeepaliveStampsAreElapsedDurations` 的时间断言已由 `5b9fe61` 改为相对 `keepaliveEpoch` 的进程年龄，本次以 `-count=5 -shuffle=on` 复核；新增 `TestTransportShutdownWaitsForPendingSetup`、`TestTransportShutdownHonorsContextWhilePending`、`TestTransportShutdownWithClosedConnection` 与 `TestMapPublishError` 补齐 `Transport.Shutdown`/`flushShutdown`/`mapPublishError` 分支覆盖，客户端 `keepaliveIdle`/`keepaliveIdleExpired` 注释明确为设计上不会调用。不改 Go API、线协议、选项默认值与预算断言。

### 性能与内部

- **响应元数据预算并入 `parseFrame` 规范化遍历（N11）**：`canonicalizeHeadersWithResponseMetadata` 在既有 header 规范化同一次遍历中统计 `Connect-Res-*` 的存在性与字节数并缓存到 `frame`，`mergeResponseMetadataLocked` 不再对每条数据消息二次扫描全部 header。首帧后封口、`WithHeaderMaxBytes` 累计预算（含无法解析但前缀匹配的键）、方向校验与晚到元数据拒绝语义不变；`responseMetadataUsage` 已删除。 包内 `frameKind` 同时收紧为 `uint8` 枚举（`String()` 返回线名），使 `frame` 保持 48 字节；linux/amd64 实测 `BenchmarkParseFrame` 48 B/op、`BenchmarkUnary` 52 allocs/op、`BenchmarkBidiPingPong` 42 allocs/op（字节数均低于原有预算），既有预算断言未放宽。
- **每消息分配收敛（ADR-094）**：`Codec.UnmarshalRead` 的 `*bytes.Reader` 改为 `sync.Pool` 复用（契约规定 `src` 仅调用期间有效），帧流 `Send` 复用 `encodeBufferPool`（`Send` 同步 `PublishMsg`，`publish` 返回前已拷贝 payload；客户端 outbox 只含控制帧，`outboundFrame` 不再带 payload 字段），入站帧改走 `parseFrameInto` 栈帧（局部变量名 `inbound`，避免与类型同名）。`BenchmarkUnary` 52 → 50 allocs/op、`BenchmarkBidiPingPong` 42 → 33–34、`ServerStreamWindow/window=16` 18,409–18,413 → 14,278–14,284 allocs/op（-22% 对象、-14% 字节）；预算收紧为 50/4920 与 34/2170；另补 `BenchmarkUnaryDeadline`（每次调用 `context.WithTimeout` 的一元调用，覆盖可取消调用注册的 context watcher）并设预算 65/5976，实测 65 allocs/op、5,937–5,939 B/op（`-count=3`）。不改线协议、Go API 与默认值（`WithWindow(16)` 保持），自定义 `sliceReader` 与预分配 header map 实测无收益不做；新增 `docs/production-deployment.md` §5.1 窗口与合批调优说明，修正 `BenchmarkServerStreamWindow` 的过期注释。ADR-069 事实 3/决策 4 的帧流部分由 ADR-094 supersede。

### 证据

- 新增回归：`TestRejectClosedWithoutReplyIsSilent`、`TestUnaryReceiveEarlyReturnReleasesTheRequestPayload`、`TestMetricsPublishFailuresFrameStream`、`TestMetricsPublishFailuresCountsFailedAttempts`、`TestMetricsPublishFailuresUnaryCall`、`TestFinalizeClaimsTerminalState`、`TestUnaryCleanupWaitsForAbortStatusPublish`、`TestCanonicalizeHeadersWithResponseMetadata`、`TestTransportShutdownWaitsForPendingSetup`、`TestTransportShutdownHonorsContextWhilePending`、`TestTransportShutdownWithClosedConnection`、`TestMapPublishError`、`TestReleaseUnmarshalReaderResets`，并复用既有响应元数据、keepalive 与关停用例。默认/夜间 `trustlab` 证据与 `ci`/`nightly` 在 `v1.1.0` 冻结提交上重跑（锚点记录在 `docs/v1.0-release-checklist.md` §10，落在 tag 之后的文档提交）；ADR-085/ADR-086、ADR-087、ADR-088、ADR-089、ADR-090、ADR-091（新增 `unary_context_watch_test.go`）、ADR-092（新增 `unary_server_disconnect_test.go`）、ADR-093（`TestMountWarnsAboutUnboundedCallDuration`）、ADR-094（`TestReleaseUnmarshalReaderResets` 与更新的基准预算）、ADR-095（`server_panic_test.go` 的 `TestServerHandlerPanicCleansUpAllStreamTypes`、`TestLoggerHandlerPanicDoesNotSkipServerCleanup`、`TestLogHelpersContainHandlerPanic`）、ADR-094（`TestServerStreamReceiveSingleRequestEdges`、`TestUnaryFinishSendPublishesPendingAbort`、`TestLogHelpersIgnoreNilOptionsAndLogger`、`TestSaturateIntClamps`；覆盖率 `finishSend` 64.3% → 100%、`logWarn`/`logError` 80% → 100%、`serverStream.Receive` 57.1% → 85.7%、总计 91.5% → 92.0%）、tracker §18/§19/§20/§21/§22/§23/§24/§25/§28。
- **共享池丢弃的爆炸半径与隔离回归**：新增 `TestTransportPoolDropEndsEveryInflightCall`（同一 `Transport` 的多条在飞 bidi 流与一元调用均以 `DataLoss` 结束、handler 收到取消、清理归零、之后新调用仍可服务）、`TestTransportPoolDropIsIsolatedToTransport`、`TestServicePoolDropEndsEveryInflightFrameStream`（同一 `Service` 的 bidi/服务端流/客户端流全部以 `DataLoss` 结束、不经请求池的一元调用不受影响、之后新调用仍可服务）、`TestServicePoolDropIsIsolatedToService`。四者直接调用 `runPool` 丢弃分支使用的 `abortStreams`（nats.go 无法确定性强制池 channel 溢出），与既有 `nextPoolDrop`、`runPool` 与真实队列溢出用例互补；不改生产代码、Go API、线协议或选项默认值，文档同步见 `docs/code-review-tracker.md` §26、`docs/observability.md` §8、`docs/stream-lifecycle.md` §5 与 `docs/production-deployment.md` §7。
- **1.1.0 收口与验证续批（仅新增测试与文档）**：`TestShortUnaryBurstRetiresResources`（32 worker × 100 次带可取消 ctx 的短一元调用后注册表 `streams`/`cancelRoutes`/`unaryLive`/`routes` 归零、goroutine 回落、存活堆增量有界）、`TestConcurrentStreamsBoundWindowGoroutinesAndRetire`（64 条并发 bidi 流在 `WithWindow(4)` 下每流最多 4 条无 credit 的发送被允许、在飞 goroutine 增量上限 `5N+N/4`、存活堆上界 `128 KiB/流`，关闭后注册表与 goroutine 回落、堆不残留）、`TestServiceRunPoolAbortsCallsOnNewDrop`（fake `Dropped` 计数经真实 `runPool` 触发 `abortStreams`，在飞流收到 `DataLoss`、handler 取消、服务注册表清空且池不关闭、新一元调用成功；补齐 §26 记录的接线缺口）、`TestConcurrentTerminationCausesStress`（四流型各 3 轮，并发触发 cancel/`Service.Shutdown`/`Transport.Close`/客户端连接关闭，deadline 轮另与本地计时器对撞；调用方终止码限定、第二次 `Receive` 同码、双端 `StreamStarted`/`StreamEnded` 各一次、handler 停止、注册表与订阅清空）、`TestLeafNodeCarriesACLPermissions`（真实 hub/leaf 链路叠加每用户收窄 ACL，覆盖四流型与取消，发布/订阅零权限告警）。另在本机 WSL2 启动三节点 `nats-server` v2.15.3 路由集群并设 `max_subscriptions: 64`，设置 `CONNECTNATS_CLUSTER_URL` 与 `CONNECTNATS_REQUIRE_CLUSTER=1` 实跑 `TestClusterEndpoints`、`TestClusterPoolCrossNodeUnary`（5000 次跨节点调用）、`TestClusterPoolLowSubscriptionLimit`（64 订阅上限下 200 并发）与 `TestClusterPoolFootprintAcrossNodes`（512 在飞）全部通过；该实测仍是同机三节点，不代表跨机器拓扑。文档同步见 `docs/code-review-tracker.md` §27、`docs/stream-lifecycle.md` §5、`docs/observability.md` §8 与 `docs/production-deployment.md` §2/§12。

## [1.0.3] - 2026-12-15

> **1.0.3（已发布）**：兼容补丁，不改线协议、Go API 或选项默认值。汇总 1.0.2 之后的一元/流式边界修复、构造期校验与可观测性修正；部分非法配置的失败点从首次调用提前到构造期，关停窗口内的请求改为返回 `Unavailable`。最低 Go 补丁版本由 1.27.4 提升到 1.27.5，以纳入标准库安全修复。证据由作者本地 `trustlab` 生成、可按需提供；route/leaf 跨主机、跨机器 WAN 与网络分区仍未验证。

### 修复

- **一元发送与终止的竞态**：取消令牌只在真正发布时消费，`Send` 在 `PublishMsg` 返回后复查终止态并补发取消；`Receive` 在同一临界区内判定「已收响应」与「ctx 终止」，已到达的响应不再被 ctx 错误覆盖；`Send` 入口拒绝已结束（`io.EOF`）、已取消（`Canceled`）与并发第二次发送（`Internal`）的调用，不再白付一次 marshal 或重复上线请求。帧式客户端流的 `CloseSend` 改为发布成功后才置位，失败后可重试，不再谎报成功让服务端永久等待结束帧。
- **一元请求与响应标量头严格读取**：请求的 `Connect-Compressed` 以及响应的 `Connect-Error-Code`/`-Message`/`Connect-Content-Encoding`/`Connect-Compressed` 改用严格读法；重复值或非 `0`/`1` 返回 `Internal`，不再把重复错误码读成成功或让压缩体绕过解压。`parseTimeoutHeader` 对重复值同样报 `Internal`，不再改写成 `InvalidArgument`。
- **帧式 unary 判定以注册表为准**：注册为 unary 的方法走帧式 `open` 时一律拒绝；注册为流方法却被声明为 unary 时按注册表正常服务。
- **请求体与接收队列资源**：一元响应 `Receive` 同时清指针与内嵌的 `requestData.raw`；接收队列排空后按阈值收缩（小数组复用，超过 1024 槽置 nil）；`WithInboxPrefix` 含 `/` 的请求前缀在构造期拒绝。
- **严格输入校验与上界**：`WithCodecs`/`WithCompressors` 的 nil 元素、非法 compressor 名、非 token 的 `Connect-Accept-Encoding` 元素、空 subject token 在构造期或解析期拒绝；`WithWindow`/`WithReadBuffer` 超过 `maxBufferCount`（2^31−9）改为构造失败（此前构造成功后建流时 panic）；`open` 缺失或为空的 `Connect-Stream` 按规范返回 `InvalidArgument`。
- **终态与 trailer 清洗**：帧式 `end` 不可表示的 trailer（非法键名或值含 CR/LF/NUL）在编码侧丢弃，发布前再逐条过滤并记日志，避免对端丢弃整条 `end`；两个拼写规范化到同一 trailer 名时返回 `Internal`；header 副本与日志值统一清洗 CR/LF/NUL。
- **拒绝路径与池订阅**：帧式 `open` 拒绝在首次报 `ErrMaxPayload` 时降级重试一次并记 WARN；池订阅的重复拒绝改用探针区分旧错误与本次拒绝，避免把旧 `LastError` 当成本次失败或静默放行。
- **关停与配置告警**：关停窗口内到达的帧式 `open` 回 `end` 帧、单消息请求回 `Unavailable`（此前静默丢弃）；`Service.Shutdown` 的并发调用等待 flush 完成（自身 ctx 到期则放行），`Transport.Shutdown` 成功路径等待池 demux 退出，`finalize` 先置 `finished` 再取消，避免发布失败被改写成 `Canceled`；`WithMaxConcurrentCalls(0)` 且配置 logger 时新增一条无界预算 WARN。
- **流式解码与统计一致性**：流式响应解码改用调用方 ctx，clean end 释放调用 ctx 后已排队响应不再被取消感知 codec 误判为取消；`WithCodecs` 未指定发送 codec 时回退到列表首个 codec（默认仍为 proto；显式 `WithSendCodec` 继续严格校验）；一元重复响应计入 `ProtocolErrors`；`DroppedMessages`/`NumRequests`/`NumErrors` 在 32 位平台饱和而非回绕；`StreamTracker.Live` 单次原子读；`frameQueue` 溢出后到达的丢帧同样计数；`StreamStarted`/`StreamEnded` 先判空回调再构造快照。
- **micro 与错误映射**：`micro` 扇出对单服务失败继续其余服务，仅连接级错误中断；`publishRawLocked` 补齐 `ErrConnectionDraining`/`ErrHeadersNotSupported` 映射。

### 性能与内部

- 一元调用不再为每次调用常驻 watcher goroutine（`wake` 通道 + `Once` 字段取代 `sync.Cond`/闭包）；常量 header 值共享、路由表改普通 map + 锁、procedure/subject 缓存、接收队列复用底层数组、一元编码缓冲池化（`PublishMsg` 返回即归还，上限 64 KiB）。`BenchmarkUnary` 与 `BenchmarkBidiPingPong` 的分配预算随之下调。
- 测试、门禁与文档：新增文档一致性测试、复杂度与 `nolint` 门禁、分配预算断言、C6 锁持有探针与 leaf/WAN 可复现测试；`connectnats-vet` 的七处判定修正、`example/` 示例的 deadline/错误口径/凭据脱敏修正、CI 与 nightly 的逐节点 varz/soak 上限/三模块漏洞扫描修正（`example/`、`tools/` 为独立模块，各自按自己的 tag 线发布）。

### 兼容性说明

- 可见行为大部分收紧：非法配置由「构造成功后运行期失败/panic」改为「构造期失败」；关停窗口内请求由静默丢弃改为 `Unavailable`；帧式 `open` 缺失或为空 `Connect-Stream` 由容忍改为 `InvalidArgument`。唯一放宽是 `WithCodecs` 未指定发送 codec 且列表不含 proto 时由构造失败改为使用首个 codec。
- 一元调用不再派生 ctx、无常驻 watcher：ctx 结束且调用方既不 `Receive` 也不 `Close` 时，库不再自行释放资源；按 connect 契约在放弃时 `Close`（`CallUnary` 自带 `defer stream.Close()`）。`Send` 中阻塞的自定义 codec 也不再观察到本地取消（调用方 ctx 仍是上界；标准 codec 都在内存 buffer 上、不会阻塞）。
- **最低 Go 补丁版本 1.27.5**：`go.mod`（含 `example/`、`tools/`）的 `go` 指令由 `1.27.4` 提升到 `1.27.5`，纳入标准库 GO-2026-7037/7038/7039/7049/7051/7052 的修复。Go API、线协议与选项默认值不变；低于 1.27.5 的工具链会被 `govulncheck` 判失败。
- 已知限制不变：C6（背压时网络 I/O 在流状态锁内）、P1-01（`max_subscriptions` 苛刻条件下的静默放行）、`Shutdown` 不排空、`Connect-Req-*` 可伪造；route/leaf 跨主机、跨机器 WAN 与网络分区未验证。详见 `docs/code-review-tracker.md` §16、ADR-082/ADR-083 与 ADR-084。

### 证据

- 默认规格 `35 gate(s), 49 mutation(s), 33 claim(s)`；默认与夜间证据在打 tag 的冻结提交上重跑。

## [1.0.2] - 2026-12-10

> **1.0.2（已发布）**：兼容补丁，不改线协议、Go API 或选项默认值。1.0.1 已覆盖 `end` 帧、一元状态与一元成功响应；本版补上最后一条对端可见的终态路径——被拒绝的一元请求。

### 修复

- **被拒绝的一元请求也会降级重试**：`rejectUnary`（协议校验、缺 procedure、预算/并发/关停、未知方法）此前只发布一次。拒绝文案会嵌入 procedure 与 subject，长 procedure 足以让 `len(payload)+len(headers)` 超过 `max_payload`；此时调用方收不到 code，只能等到自己的 deadline。现在首次报 `ErrMaxPayload` 时改用 code-only header 与 code-only 正文重试一次，保留 `error.code`、丢弃 message 与 details；code-only 仍放不下时行为与之前一致（WARN + 计数）。

### 证据

- 默认规格 `35 gate(s), 49 mutation(s), 33 claim(s)`，新增 gate `reject-publish-budget`、claim `C33` 与变异 `unary-reject-no-retry`；默认与夜间证据在打 tag 的提交上重跑。

## [1.0.1] - 2026-12-10

> **1.0.1（已发布）**：兼容补丁，不改线协议、Go API 或选项默认值；1.0.0 仍是第一份冻结规范。证据由作者本地 `trustlab` 生成、可按需提供。

### 修复

- **发布预算按 payload+header 计，超限后降级重试一次**：NATS 的实际上限是 `len(payload)+len(serialized headers)`，而 `encodeEndStream` 只能按 payload 预判。`end` 帧、一元状态与一元成功响应现在在首次发布报 `ErrMaxPayload` 时各重试一次：`end` 与状态保留原 `error.code`（状态还保留 message），成功响应保留正文；metadata/trailer 在重试中丢弃。此前这类响应只记 WARN 并计数，对端收不到终态，只能等到自己的 deadline。若 code-only 载荷仍放不下（`max_payload` 小于约 30 字节），行为与之前一致：发布失败、WARN + 计数。
- **codec 名构造期缓存（N10）**：`codecNames()` 由 `newOptions` 构造一次，`unary_server.go` 的每请求解析与 `connectnats.go` 的 `openPolicy()` 共用同一只读切片；此前两条路径每次都重建切片并逐个调用 `codec.Name()`。无 API 或线协议变化。

### 证据

- 默认规格 `34 gate(s), 48 mutation(s), 32 claim(s)`，新增 gate `publish-budget`、claim `C32` 与 4 条变异（`codec-names-per-call`、`end-max-payload-no-retry`、`unary-status-no-retry`、`unary-send-no-retry`）；默认与夜间证据在打 tag 的提交上重跑。

## [1.0.0] - 2026-12-10

> **1.0.0（已发布）**：v1 线协议与 Go API 在本版本冻结，1.x 只发布兼容变更，不兼容留到 v2.x。预览期这一节叫 `[0.9.0]（未发布）`，随本版本改名，没有单独的 `v0.9.0` tag。证据由作者本地 `trustlab` 生成、可按需提供；route/leaf 拓扑、跨机器 WAN 与网络分区未验证，基准只覆盖 loopback/单机。

### 变更

- **模块路径改为 `github.com/chenjpu/connectnats`（破坏性）**：原 `connectrpc.com/connectnats` 没有 vanity import，`go get` 无法解析。0.1.0 从未发布，因此没有历史导入路径需要兼容；1.0.0 是第一个可被正常拉取的版本，沿用同一模块路径。本节标题在预览期写作 `[0.9.0]（未发布）`，1.0.0 发布时改名为 `[1.0.0]` 并写上日期。
- **协议统一为 v1（破坏性）**：一元调用改为单消息——一条请求、一条响应，无 `open`/`ready`/每调用 `reqInbox`，happy path 2 条消息、1 个 RTT；取消改为服务级 `<prefix>.<service>._cancel.<streamID>`，每个服务一条常数订阅（不参与 queue group）、无 ack。流式调用保留帧形态。两种形态都声明 `Connect-Protocol-Version: 1`，由 1.0.0 冻结；帧式一元的入口已删除，用错形态得到 `Unimplemented`。本机 loopback 双连接实测（相对 v0.2 帧式一元）：每调用 2.00 对 5.00 条消息，饱和吞吐 2.0–2.3×，顺序延迟 1.18–1.30×——本机数字，不是跨机器承诺。
- **默认单消息上限改为 4 MiB**：`WithReadMaxBytes` 的默认值从 0（不限）改为 4 MiB，与 connect 的 HTTP 传输一致；需要更大消息时显式调大或设为 0。超限仍为 `ResourceExhausted`。
- **每流字节预算（`WithStreamMaxBytes`）**：限制一个流中尚未被应用取走的 payload 字节总量，超限以 `ResourceExhausted` 终止该流。默认关闭；`WithWindow(0)` 时必须在两侧显式设置，否则 `NewTransport`/`Mount` 返回配置错误。
- **`WithMaxConcurrentCalls` 同时约束客户端**：除服务端并发处理数外，现在也限制单个 Transport 的活跃流数，默认 1024；超限时 `NewClientStream` 立即返回 `ResourceExhausted` 且不注册路由。`0` 表示不限；服务端此前对 `0` 会拒绝所有调用，此版本修正为不限。
- **客户端响应 inbox 池化**：每个 `Transport` 只订阅一条 `<inboxPrefix>.<transportToken>.*.resp`，每个 RPC 只注册一个 `streamToken` 路由，订阅足迹与并发无关（ADR-028）。
- **服务端请求 inbox 池化（破坏性）**：每个 `Service` 只订阅一条 `<inboxPrefix>.<instanceToken>.*.req`；`open` 携带的 `Connect-Request-Subject` 被忽略，改由 `ready` 返回服务端分配的完整请求 subject。订阅足迹不再随并发增长（ADR-029）。
- **协议文档补齐状态机与迟到帧语义**：`protocol.md` §12 新增客户端/服务端状态表与「帧 × 状态」矩阵；明确 `end`/`cancel` 之后的迟到帧在移除池路由后不可见、不计数（D4），并记录 `credit`/`ping` 在 `ready` 之前到达时接收方当前的宽容行为。P18-E 补充：路由移除**之前**、但 `end` 已发布或已 `terminating` 的迟到帧会在 `handleInbound` 处丢弃并计入内部 `lateFrames`，不推进窗口或 pending。
- **bidi 退出 experimental（ADR-030）**：双向流与其余三种流型共用同一套会话、credit、终止与保活机制，README、包文档与设计文档不再标记 experimental。无 API、无线协议、无默认值变化；v0.1.0 的历史条目保留当时的声明。
- **结果不确定性与重试语义**：`README` 新增六阶段表与重试规则，`design.md` §12.4 与包文档声明「已提交但响应丢失」无法从传输层区分；`DataLoss` 只表示消息缺失，不表示业务未执行。无 API 或线协议变化。
- **错误降级保留原 code**：`end` 超过 `max_payload` 时先丢 `details`，仍超限则去 `metadata` 与 `message`、保留原 `code`；不再整体替换为 `resource_exhausted`，避免「错误消息太长」被调用方误判为资源问题。完整错误仍写入本地日志。
- **一元错误 message 的 header 副本截断到 1 KiB**：`Connect-Error-Message` 只是正文 message 的前 1 KiB（UTF-8 边界内），完整 message 在 end-stream JSON 正文里；长错误不再先撞 header 预算而变成 `ResourceExhausted`。
- **一元零响应统一为 `Unimplemented`**：handler 正常返回但未 `Send` 时，服务端报 `unary stream has zero messages`，与 connecthttp 客户端的判定一致（原为 `Internal`）。
- **一致性用例扩到 19 个**：`TestConformance` 继续与 `connectinprocess` 对跑，新增错误清洗、空消息/大消息/超长错误、deadline、取消、服务端流空响应与错误、`CloseSend` 后 `Send`、200 条客户端流等用例。
- **`Mount` 在订阅被拒时返回 `PermissionDenied`**：此前方法 subject、`$SRV.>` 或请求池被 NATS 拒绝时，`Mount` 仍返回成功的 `Service`，只是永远收不到调用（客户端的响应池拒绝则由 `NewTransport` 同步报错）。现在两者都在 flush 后比对 `Conn.LastError()`。发布权限的拒绝仍无法同步发现，只能在 deadline 到期时表现为 `DeadlineExceeded`；部署后需要跑一次真实调用。
- **`WithMicroDiscovery` 的权限要求写明**：除 `$SRV.>` 订阅外，还需要能发布到监控方 reply inbox（通常是 `_INBOX.>`，或用 `allow_responses`）；原文说「不需要额外发布权限」是错的。
- **micro 发布名改为按点换横线推导**：`/acme.files.v1.FileService/Put` 现在发布为 `acme-files-v1-FileService`，标准 protobuf 生成代码无需任何配置即可被 `nats micro ls` 看到；需要缩短或消歧时用 `MicroServiceInfo.Name` 覆写。此前要求服务名本身是单 token，导致带 package 的服务（几乎所有生成代码）启用适配器即被 `InvalidArgument` 拒绝。推导或覆写后重名时 `Mount` 返回 `InvalidArgument`，避免两个服务应答同一个 `$SRV.PING.<name>`。
- **接收路径少一次 header 复制与一次 subject 拼接**：`canonicalizeHeaders` 在键已全部规范时直接返回收到的 map（nats.go 每条消息新建 Header 且交付后不复用、不改写），`Transport` 按 procedure 缓存 open subject。本机 loopback 基准（相对优化前）：`BenchmarkUnary` 6952→5675 B/op、87→80 allocs；`BenchmarkBidiPingPong` 3548→2735 B/op、50→46；`BenchmarkParseFrame` 448→48 B/op、3→1 allocs。不是跨机器承诺。

- **尺寸默认值不变，补有效上限告警**：`WithReadMaxBytes`（4 MiB）、`WithMaxConcurrentCalls`（1024）、`WithStreamMaxBytes`（关闭）保持原值——改默认只会静默改变吞吐或内存，没有测量支撑。新增：`NewTransport`/`Mount` 在 `WithReadMaxBytes` 大于服务端 `max_payload` 且配置了 logger 时打一条 WARN；文档写明有效接收上限是 `min(WithReadMaxBytes, max_payload)`，并给出每流与总量的内存公式。
- **取消按 subject 中的服务名限定作用域**：服务端现在比对 `<prefix>.<service>._cancel.<streamID>` 里的 service token 与调用的注册服务名，不等则静默丢弃。此前同一 `Service` 挂载多个服务时，写进另一个服务 `_cancel` 子树的取消会命中该调用。不改变线格式与 `Connect-Protocol-Version`：正确发送方本来就从 procedure 推导服务名。新增 `cancel_negative_test.go` 钉住未知/已完成/跨服务 streamID、取消风暴与同账号伪造六类行为，并在 `protocol.md` §13.3 写明「service token 是作用域，不是凭据」。
- **客户端响应池也读取 `subscription.Dropped()`**：服务端请求池早已在计数增长时把在飞调用以 `DataLoss` 结束，客户端响应池此前完全没有读，属于同一 nats.go 行为的两端不对称。现在两侧共用同一条累计计数规则和同一段订阅建立代码；丢弃只作废在飞调用，池继续服务新调用。与 `DeadlineExceeded` 的区分、以及「安静的池不轮询」这一限制写入 `docs/observability.md` §8。
- **终止矩阵补齐，并发现两处真实不一致**：`termination_matrix_test.go` 覆盖四种流型 × 五种本地终止原因（deadline / cancel / 连接关闭 / `Service.Shutdown` / `Transport.Close`），每个格子断言调用者 code、双端 `StreamStarted`/`StreamEnded` 各一次、handler 的退出时机，以及 `Shutdown` + `Close` 后一元计数、帧流、取消路由、池路由与订阅全部归零。矩阵暴露：(1) 一元调用被 `Transport.Close`/`Shutdown` 中止时只做本地清理、不发布 `_cancel`，handler 会跑到 deadline 或 `Service.Shutdown`，而帧形态会通知对端——现在 `unaryCall.abort` 发布同一条 best-effort 取消；(2) 一元对端取消的 `StreamEnded` 经 `connectErrorOf(context.Canceled)` 变成 `Unknown`，现在记 `Canceled`。不改变线格式与默认值；矩阵、注册表清单与已声明缺口（单消息一元 + 连接断开只能等 deadline/`Shutdown`）见 [`docs/stream-lifecycle.md`](docs/stream-lifecycle.md)。

- **所有路由标识改用 `crypto/rand.Text()`**：`instanceToken`、`routeToken`、客户端 `streamID`、每 `Transport` 的池前缀与 micro 实例 id 不再来自 `nuid`。NUID 是「每进程一个随机前缀 + 固定步长递增序列」，合法调用者打开两条自己的流就能从 `ready` 采样并推算别人的下一个 token；micro 回复的 `id` 还与路由 token 同源。现在每个标识都是 128 位 CSPRNG 编码的 26 字符 base32，micro `id` 单独生成。线协议不变（仍是「22 字符以上不可预测随机串」），inbox 语法与 ACL 规则不变；CSPRNG 失败直接 panic，不降级。详见 ADR-036。

- **credit 记账后置到发布成功之后，`ping` 在有限窗口下重述累计值**：`markCredited` 现在只在帧发布成功后调用，独立 `credit` 帧与 piggyback 两条路径都如此；发布失败保持未告知，不再把「本地算出」当成「对端已知」。`window > 0` 时每个 `ping` 都携带当前累计 `Connect-Consumed`，使一条本地已发出但在网络上丢失的 credit 帧能在下一个保活周期补上，发送方不会永久停在窗口边界；`window == 0` 的报文不变，不产生 credit 噪声。真实网络丢帧没有可靠注入点，回归测试证明的是「失败不记账 + 下一帧/下一个 ping 补带同一累计值」。详见 ADR-037。

- **入站边界与回调 panic 隔离（P18-E）**：客户端现在用自己配置的 `inboxPrefix` 校验 `ready` 的 `reqInbox`（伪造的前缀外 subject 以 `Internal` 终止，删除只查形状的 `validateRequestSubject`）；`Connect-Window` 上限 `2^31-1`、`Connect-Timeout-Ms` 上限 `MaxInt64/1ms`，超界在 `open`/一元请求上返回 `InvalidArgument`、在 `ready` 上返回 `Internal`；一元成功路径补上 `validateInbox`，与错误路径对称；一元 `Receive` 取走请求后释放请求体。Metrics 运行期回调的 panic 现在被恢复、记 `connectnats: panic in callback` 并计数，服务端不再因用户回调 panic 终止进程；客户端构造期的 `StreamStarted` 仍清理后原样抛出（既有契约）。`end` 之后到达的迟到帧被丢弃且不推进窗口/pending；`headers`/`end` 发布失败记 WARN 并计数。micro 发现回复拒绝通配符与 `$` 根命名空间。新增 `FuzzProtocolValidation`。详见 ADR-038。
- **存活判定与一元预算（P18-F2）**：`sendKeepalivePing` 拿不到发送锁时返回内部哨兵 `errPingDeferred`，**不推进发送时钟**，共享循环在 `min(interval/4, 1s)`（下限 10ms）后重试——只接收、不主动出帧的流不会再因为连续错过 ping 而被对端判死。`WithStreamIdleTimeout` 的进展只认数据帧，以及让发送窗口**前进**的 `Connect-Consumed`；重复同一累计值的 credit 帧不再为流续命。`WithMaxCallDuration` 现在同样作用于一元调用：客户端不带 `Connect-Timeout-Ms` 时，handler ctx 仍按该上限过期。空闲超时发出的 `end` 帧发布失败时与 `finalize` 一样记 WARN 并计入 `publishFailures`；`Service` 的关闭标志改为原子读取，逐消息 dispatch 不再为它取服务锁。详见 ADR-040。

- **响应元数据一次交付，晚到按协议错误处理（P18-G）**：客户端在首个响应消息之前把 `ready`、首个 `msg`、以及首个 `msg` 之前的 `headers` 帧里的 `Connect-Res-*` 合并进 `CallInfo.ResponseHeader`，首个 `msg` 之后到达的响应元数据一律以 `Internal` 结束调用。connect 的契约是「调用方在响应到达后读取一次头部」，此前在锁内合并仍挡不住应用侧无锁读取与 reader 写入的竞态；封口后调用方不必与 reader 同步。合并也计入 `WithHeaderMaxBytes` 的累计预算（`0` 表示不限），超限以 `ResourceExhausted` 结束——`headers` 帧不占 credit、不带流字节，没有累计上限时这个 map 只受调用时长约束。详见 ADR-046。

- **结束载荷与错误日志补上边界（P18-G）**：`end` 的 trailer 键现在按 header 名规则校验，非 token 键直接丢弃（与一元 `applyTrailers` 一致），值含 CR/LF/NUL 仍是 `InvalidArgument`；被拒 `open` 的协议错误日志对 `stream`/`procedure`/`subject` 各封顶 256 字节、`error` 封顶 1 KiB 并带 `...` 标记，一条带 1 MiB `procedure` 的坏帧不再写出超长日志行。并发名额注册失败时先取消 stream 的 ctx 再回 `Unavailable`，`WithMaxCallDuration` 的 deadline 定时器不会一直持有到客户端给的期限。详见 ADR-046。

- **信封校验单一实现（P18-I）**：一元单消息与帧式 `open` 现在共用 `parseRequestEncoding`/`parseTimeoutHeader`（`envelope.go`），codec、`Connect-Content-Encoding`、`Connect-Accept-Encoding` 与 `Connect-Timeout-Ms` 只有一份实现和一套文案。随之收紧两处此前不一致的边界：重复的 `Connect-Codec` / `Connect-Content-Encoding` 在两条路径都以 `Internal` 拒绝（此前一元把重复 codec 当作缺失、把重复 content-encoding 当作 identity 忽略）；带符号、前导零、负数或超出 int64 的 `Connect-Timeout-Ms` 在两条路径都以 `InvalidArgument` 拒绝（此前一元透出 `Internal` 与解析器文案，负数则被静默当作无 deadline）。窗口、`Connect-Has-Message` 与 payload 压缩标志属于帧形态，仍由帧式路径单独校验。`window`/`timeout` 上限、错误码与 wire 格式不变；新增 `TestEnvelopeValidationMatchesBothForms` 把 11 组 header 在两形态下的 code 与文案钉在一起。

- **客户端终止入口收敛（P18-J）**：`Close`、本地 `abort`（含 keepalive 超时与协议违规）与 ctx 取消现在共用 `terminateLocked`——在锁内置终止态、写 sticky 错误、快照并清空未投递响应。此前这段语义抄了三份，新增一条终止入口就可能漏掉 CI-3/CI-4。三条路径的尾部策略保持原样：`Close` 在 `ready` 之前保留开窗宽限并只在服务端未结束时发 cancel，`abort` 记协议错误并写日志，ctx 入口静默返回。`handleEnd` 是 peer 路径，仍保留 pending 供 `Receive` 排空。无 API、wire 格式或错误码变化；不变量测试断言未改。

- **一元状态发布失败不再被吞（第三轮体检）**：单消息一元只有一条响应，没有重试，也没有 `end` 帧通道。此前 `finish` 在状态发布失败时直接返回，`StreamEnded` 仍报「干净完成」。现在先记录 handler 的终态再发布；发布失败写一条 `connectnats: failed to publish a control frame`（`frame=status`）并计入该调用的发布失败数。第一条之后到达的响应只计入内部计数，不改变对端可见行为。`logPanic` 与发布失败日志的 `stream`/`procedure`/`subject`/`error` 字段一并做与协议错误相同的截断。无 API、wire 格式或错误码变化。

- **响应元数据尽力而为，日志字段全部封顶（第四轮体检）**：一元响应的 `Connect-Res-*` 与 `Connect-Trailer-*` 无法表示为 header 时（名字非法，或值含 CR/LF/NUL），现在逐条丢弃并记 `connectnats: dropping unrepresentable response metadata`，响应本身照发；此前成功路径会因此丢掉整条响应，还把 handler 的命名 bug 报成调用方的 `InvalidArgument`，而错误路径只丢 trailer。同时把日志封顶补齐到此前遗漏的位置：`logPanic` 的 `panic` 值（1 KiB）与栈（16 KiB）、`logCallbackPanic`、`logMicroError`，以及两处「非法 reply inbox」WARN 的 `subject`。无 API、wire 格式或错误码变化。

### 新增

- `connectnats.ProtocolName`：`CallInfo.Protocol` 的公开常量（值 `nats`），按协议分支的拦截器与指标不再需要硬编码字符串。

- **两个默认关闭的调用上界**：`WithMaxCallDuration(d)` 让服务端把 handler ctx 收紧到 `min(客户端 deadline, d)`（一元与帧式都适用）；`WithStreamIdleTimeout(d)` 在 d 内没有任何进展时以 `deadline_exceeded` 结束流（`ping` 不算进展，任一方向的数据帧或前进的 credit 算）。两者只对 `Mount` 生效、默认关闭、不改线协议或现有行为。keepalive 的活动时间同时改为相对起点的单调 `time.Duration`，堆条目注销时释放流引用，`sendKeepalivePing` 用 `TryLock`，拿不到锁时短退避重试而不是把这次 ping 记成已发送。
- `WithStreamMaxBytes`：接收缓冲的本地上界，客户端与服务端都生效；按压缩后的线上字节计数，不含 header。
- `StreamMetrics.PendingMessages`/`PendingBytes`：流结束时仍未被应用消费的消息数与 payload 字节数，在 `StreamEnded` 回调中报告。
- `StreamMetrics.UnaryStage` 与 `UnaryStage` 枚举：客户端单消息一元调用结束时报告已到达的阶段——`Created`（已创建、请求未进入本地发送缓冲）、`Sent`（已交给 nats.go 写缓冲，服务端是否收到未知）、`Responded`（响应已到达，可能携带服务端错误）；服务端与帧式流为零值 `None`。只用于诊断，不改变 `DeadlineExceeded`/`Unavailable` 判定，也不提供 `Published`。
- 指标补齐到十项（活跃流与流时长由 Started/Ended 推导）：新增 `StreamMetrics.StartedAt`/`Duration`/`OpenLatency`/`SendWait` 时序字段与 `Metrics.StreamReady` 回调；新增 `DroppedMessages`（本流队列溢出）、`ProtocolErrors`（本地帧/header/状态违规，`DataLoss` 与业务错误不计）、`ReconnectFailure`（结束时连接仍在重连的 `Unavailable` 调用）与 `Subscriptions`。
- `Transport.SubscriptionCount()` 与 `Service.SubscriptionCount()`：报告本侧订阅足迹（Transport 恒为 1；Service 为服务数 + 1，另加每个服务一条 `_cancel.>` 取消订阅），与并发无关，`Close`/`Shutdown` 后为 0。
- **NATS micro（`$SRV`）发现适配器（opt-in，默认关闭）**：`WithMicroDiscovery` 让 `nats micro ls|info|stats` 等工具看到 `Mount` 挂载的服务，按 `nats.go/micro` 的 `io.nats.micro.v1.*_response` JSON 协议应答 `$SRV.PING`、`$SRV.INFO`、`$SRV.STATS` 及其 `<name>`、`<name>.<id>` 变体。启用时每个 `Service` 增加一条 `$SRV.>` 订阅（足迹 `2S+1 → 2S+2`，不参与 queue group），关闭时零订阅、零行为变化；不改变 v1 线协议，`Transport` 忽略该选项。统计复用 `Metrics.StreamEnded`（一条流 = 一次请求，只统计服务端），与用户 `WithMetrics` 组合而不是替换；`MicroConfig.Version` 必填，`num_errors` 只排除 `Canceled`、`DeadlineExceeded`、`Unavailable`、`DataLoss`，`Internal` 按业务错误计，`last_error` 截断到 1 KiB。见 [`docs/micro-adapter.md`](docs/micro-adapter.md)。
- **可运行示例 `example/`**：参考 connect-go 的 `internal/example`，提供 `PingService` 的 `.proto`、生成代码、`server` 与 `client` 两个命令，覆盖一元、客户端流、服务端流与双向流；`cd example && go test ./...` 用进程内 NATS 跑通全部四种 RPC，不依赖外部进程。`example/` 是独立模块（`replace` 指回仓库根），库的 `go.mod` 因此不携带只有示例才用的 OTel 与 `otelconnect`；CI 的 `examples` job 与 `trustlab` 的 `examples-checks` 门禁持续覆盖它（ADR-052）。
- **OpenTelemetry 接入文档与示例**：`docs/observability.md` 写明用 `otelconnect` v0.12.0 接线的方式，以及三个容易踩的默认行为——服务端不加 `WithTrustRemote()` 时 v2 会另起一条 trace 只留 link；客户端流的 client span 要等 ctx 取消才结束（上游行为，HTTP 传输同样如此）；`rpc.system.name` 是 `nats` 而非 semconv 枚举值，且不伪造 peer address。`example/otel` 可在 `example/` 目录里 `go run ./otel` 并打印 span，两个测试分别钉住信任与不信任两种链路形态。库本身不引入 OTel 依赖。
- **生产部署清单**：新增 [`docs/production-deployment.md`](docs/production-deployment.md)，把账号/ACL 的宽松与收窄矩阵、`allow_responses` 的多响应限制、subject 前缀与队列组命名、`_INBOX` 与 `max_payload`/`max_subscriptions`、重连语义、deadline 与幂等、滚动升级、日志脱敏和上线验收收敛成可执行检查表，并明确 route/leaf、分区与跨机器 RTT 仍未验证。
- **两个本地故障用例**：`reconnect_test.go` 的 `TestInflightStreamSurvivesBothSidesReconnect` 让客户端与服务端同时重连、保留在飞流，断言旧流继续、双端 `StreamEnded` 各一次、订阅足迹不变；`stall_test.go` 的 `TestSlowStreamDoesNotBlockAnotherStream` 在一个流的窗口持续占满时验证另一条服务端流正常完成，并断言取消后阻塞的 `Send` 被释放。两者不改变协议或默认值；同时澄清「broker 重启不等于对端消失」（`design.md` §8.4、`docs/stream-lifecycle.md`）。
- **测试门禁增加资源泄漏检查**：`internal/natstest` 记录每个进程内 NATS server，包级 `TestMain` 在全部测试后仍有监听者就失败并打印地址；`internal/testgate` 在同一时点检查堆增长（上限 32 MiB）与 Linux fd 增长（允许 +16）；根包继续用 `goleak` 查 goroutine 泄漏。Windows 的进程句柄计数混入 runtime 线程句柄，噪声过大，因此只检查堆与监听。CI 的 `test` 与 nightly `soak` job 另查残留 `nats-server` 进程。无 API、线协议或默认值变化。
- **跨节点低订阅上限验收**：`TestClusterPoolLowSubscriptionLimit` 在真实集群上以 200 个并发一元调用验证池化订阅——客户端与服务端各连一个节点，全部成功且服务端连接订阅数不随调用数增长。nightly `cluster` job 现在通过配置文件给三个节点设 `max_subscriptions: 64`（该值没有命令行 flag），并在 `/varz` 逐节点断言其生效，否则 job 直接失败。此前这一项只在单节点 `TestServicePoolSurvivesLowSubscriptionLimit` 覆盖。无 API、线协议或默认值变化。
- **故障注入与夜间长稳**：`fault_test.go` 覆盖「服务端在 `ready` 前消失」与「业务提交后实例失联」，两者都只能以 `Unavailable` 结束；`soak_test.go` 由 `CONNECTNATS_SOAK_DURATION` 开启，`nightly.yml` 新增独立 soak job（默认 1 小时、带 `-race`）。长稳在截止前停止发新调用，因此任何错误都判失败，并在运行中比对堆与 goroutine 增长。route/leaf 拓扑测试暂缓（2026-12-02 裁决，环境不具备）。
- **内存上界 WARN**：`Mount` 在 `WithMaxConcurrentCalls × WithWindow × 有效接收上限 ≥ 1 GiB` 且配置了 `WithLogger` 时记录 `connectnats: default memory budget is large`，附带并发、窗口、有效上限与上界字节。只提示，不改变默认值，也不拒绝调用；默认组合约 16 GiB。
- **状态机不变量测试（P18-H）**：新增 `invariants_test.go`，在锁内一次采样两端状态、锁外断言关系——本地终止清空队列、只有对端 `end` 保留队列，`received−dequeued` 与队列长度同步，`lastCredited ≤ dequeued ≤ received`，`cancelSent` 只出现在已打开且已 ready 的流上，`aborted` 必有终止原因，`rxCardinalityDone` 只出现在一元请求上，发送在飞量不超窗口，`pendingBytes` 与队列字节一致。覆盖 6 条客户端终止路径、24 轮四路并发终止、4 条服务端终止路径与逐次 `Receive` 采样。只加测试，不改生产代码、API 或线协议；两条刻意偏差（本地终止不回滚 `recv` 计数、失败路径的 `end` 不先 flush headers）写进 [`docs/state-invariants.md`](docs/state-invariants.md)。同时登记第三方复杂度评审的逐条裁决：`#3`（信封校验单一实现）与 `#4`（终止入口收敛）排到 1.0 前，其余带硬触发排 1.0 后，`#7` 否决（[`docs/optimization-plan.md`](docs/optimization-plan.md)、ADR-047）。
- **`StreamTracker`：把「流没关」变成用例失败**：`NewStreamTracker(Metrics)` 返回把 `StreamStarted`/`StreamEnded` 计数的指标与一个 `*StreamTracker`；同一个 tracker 可同时传给 `NewTransport` 与 `Mount`，`AssertNoLeaks(t)` 立即比对，`WaitNoLeaks(t, d)` 等在 `d` 内归零（`StreamEnded` 可能由清理 goroutine 异步触发，`Close` 返回与回调之间没有顺序保证）。`base` 的回调照常执行（先计数后转发），`StreamReady`/`CreditBlocked` 原样保留。它只依赖 `sync/atomic`，断言接收 `TestingT` 接口而不 import `testing`，并放在主包而非独立模块，因此与 API 同版本、不需要自引用 `require`（ADR-050）。无运行期行为、线协议或默认值变化。
- **`connectnats-vet`：把「忘 Close、没 deadline、handler 不看 ctx」变成静态检查**：同仓库嵌套模块 `tools/`（自带 `go.mod`，`golang.org/x/tools` 不进主模块依赖图）提供三条 `go/analysis` 规则——`connectnatsstreamclose`（函数内创建、既没 `Close` 也没交给他人的 `ClientStream`）、`connectnatsunaryctx`（一元调用或 `NewClientStream` 收到从 `Background`/`TODO` 派生且无 deadline 的 ctx）、`connectnatshandlerctx`（handler 字面量从不读 ctx，或把参数写成 `_`）。接入用标准协议 `go vet -vettool=$(which connectnats-vet) ./...`，**只装自有规则**，标准检查仍是另一条 `go vet ./...`——`-vettool` 是整体替换而不是扩展。三条规则都只查非测试文件：测试的 ctx 由 `-timeout` 兜底，测试里漏关的流由 `StreamTracker` 在运行期抓。被报告的行可加 `// connectnats:allow` 抑制。对库自身零告警（示例由 `examples-checks` 门禁单独跑同一工具），CI 新增 `tools` job 持续验证。见 [`tools/README.md`](tools/README.md)、ADR-051。

### 删除

- `WithProtocolVersion3`（自一元改为单消息后一直是无效果的空操作）。
- 帧式一元的服务端入口与测试开关；一元只能走单消息，流式只能走帧。
- `Connect-Protocol-Version` 的 `2`/`3` 字面量与 `v3_*.go` 文件名；源码统一为 `unary_*` 与 `protocolVersion = 1`。

### 文档与供应链

- 三份评审（外部、自查、核验）加状态头与稳定 ID：基线 `f7d3940`、行号会漂移；自查条目标为 `SI-1`–`SI-8`，修复状态统一记在 `docs/code-review-tracker.md`。
- `decisions.md` 新增 ADR-041（一元单响应与发送计数后置）、ADR-042（`Shutdown` 是立即中止，`WithShutdownGrace` 留 1.0 后）、ADR-043（预览期不打 tag、1.0.0 才冻结、维持 `go 1.27.4`）、ADR-044（配额默认值与 `0` 值语义）、ADR-045（1.0 后重构的触发条件）。
- README 新增「`0` 值语义」矩阵与调用方身份、`Shutdown` 不排空、`Close` 无超时、慢消费者爆炸半径、回调同步执行等已知限制；`production-deployment.md` §7/§9 同步。
- 新增 `docs/README.md` 文档索引（类型/状态/入口）；`dev-environment.md` §4 改为自描述提交标题。
- 新增 `SECURITY.md` 与 `.github/dependabot.yml`；CI/nightly 的 Actions 固定到提交 SHA，由 Dependabot 每周提更新。
- 依赖升到当前版本：`connectrpc.com/connect/v2` v2.1.0、`go.opentelemetry.io/otel*` v1.48.0、`google.golang.org/protobuf` v1.36.12、`golang.org/x/tools` v0.53.0（仅 `tools/`）；Actions 固定到 `checkout` v7.0.1、`setup-go` v7.1.0、`golangci-lint-action` v9.3.0（Dependabot 的 8 个 PR 合并为一次提交，SHA 逐个核对过）。
- `example/` 拆为独立模块：库的 `go.mod` 不再要求 `otelconnect` 与 OTel SDK（实测只 import 库的消费者，`go.sum` 里没有 `opentelemetry` 条目）；`example/go.mod` 用 `replace` 指回仓库根，CI 的 `examples` job 与 `trustlab` 的 `examples-checks` 门禁持续覆盖（ADR-052）。
- `v1.0-release-checklist.md` 新增 §6「已知问题（未关闭）」，覆盖跨机器/分区未验证、锁内 I/O、指标惰性构造、`nats:2` 未固定 digest、证据仅本地等边界。

### 升级说明（0.x → 1.0.0，破坏性）

- 1.0.0 是第一份冻结的线协议规范。0.x 的线协议没有稳定承诺（v0.1 的每调用 `reqInbox`、v0.2 的服务端分配 `reqInbox`、以及原型中的单消息一元），与 1.0.0 不互通；升级时客户端与服务端必须同时进行。
- `Connect-Protocol-Version` 统一为 `1`：缺失或不可解析为 `InvalidArgument`，不等于 `1` 为 `Unimplemented`。一元调用没有 `open`，版本在请求 header 上；流式的版本在 `open` 上。
- 一元只能发单消息，流式只能发帧；用错形态以 `Unimplemented` 拒绝，不会落回另一种形态。
- 流式 `open` 不再携带 `Connect-Request-Subject`；服务端在 `ready` 中返回分配的请求 subject。客户端在 `ready` 之前只能发送 `open`。
- 服务端每个 `Service` 只保留一条 `<inboxPrefix>.<instanceToken>.*.req` 订阅；请按此调整 NATS ACL 与 `max_subscriptions` 预期，订阅足迹不再随并发增长。
- micro 发现默认关闭，不启用时不需要任何新权限；启用后服务端还需 `subscribe: $SRV.>`，并在 `MicroConfig.Version` 中显式给出服务版本。它只应答 `$SRV.>` 控制 subject，不参与数据面。
- 默认值：`WithReadMaxBytes` 为 4 MiB；`WithStreamMaxBytes` 默认关闭（`WithWindow(0)` 时必须显式设置）；`WithMaxConcurrentCalls(0)` 表示不限。
- 新增 `Transport.Close` / `Transport.Shutdown`；不会关闭调用方持有的 `*nats.Conn`。
- 一元取消需要调用方 `publish: <prefix>.<service>._cancel.>` 权限，且方法名不得以 `_cancel/` 开头；名字恰好是 `_cancel` 仍合法。
- 完整发布门禁与回滚步骤见 [`docs/v1.0-release-checklist.md`](docs/v1.0-release-checklist.md)。`ci` 与 `nightly` 已在被 tag 的提交上通过，`v1.0.0` 与 `tools/v1.0.0` 同日打签名 tag；route/leaf 拓扑与网络分区未验证。

## [0.1.0] - 2026-11-30（未发布）

0.x 线的开发快照。tag `v0.1.0` 已于 2026-12-02 删除（从未推送），因此这个版本从未被任何人拉取过；记录在此只为说明 1.0.0 之前存在过什么，不构成兼容承诺。

首个可用版本：基于 connect-go v2 的 NATS 传输。

### 新增

- `NewTransport`：把 `*nats.Conn` 包装成 connect-go v2 客户端传输，可直接交给 `connect.NewClient` 与生成代码。
- `Mount`：把 `connect.Server` 挂到 NATS 连接上，按 procedure subject 路由；同一 queue group 的多实例分摊 `open`。
- 一元、服务端流、客户端流与双向流（experimental）。
- 显式 `ready` 握手、每 RPC 的 `reqInbox`/`respInbox`、单调序号与消息条数 credit 流控。
- 压缩协商（`Connect-Content-Encoding`/`Connect-Accept-Encoding`），支持 `WithSendCompression` 与 `WithCompressMinBytes`。
- 选项：subject/inbox 前缀、queue group、codec/compressor、单消息与 header 预算、窗口、保活、并发上限、发送停滞超时、日志与指标。
- `ClientInfoForContext`/`ServerInfoForContext`：流 ID、subject、queue group 与脱敏后的 `ServerURL`。
- 可选的 `WithLogger`（只记录协议异常、handler panic 与流建立失败）与 `WithMetrics`（流起止、终止错误、credit 等待）。
- 与 `connectinprocess` 对跑的契约测试，以及 unary、bidi ping-pong、服务端流吞吐的发布基线。

### 已知限制

- **at-most-once**：core NATS 不重传。序号缺口会以 `connect.CodeDataLoss` 暴露；需要跨重连的可靠投递时请使用 JetStream 或应用层确认。
- **单条消息上限**：消息与 `end` 载荷必须小于服务端 `max_payload`，超限映射为 `ResourceExhausted`。v1 不做分块（chunk）。
- **bidi 为 experimental**：已可端到端使用，但语义可能在 v1.0.0 前调整。
- **传输层不自动重试**：是否重试由调用方根据 `connect.Code` 与 `Spec.IdempotencyLevel` 决定。
- **`allow_responses` 与权限**：本实现不依赖 NATS request/reply 的 `allow_responses`；但若账号 ACL 使用它，默认每个请求只允许 1 个响应，服务端流/双向流需要放宽 `max` 或直接授予 `publish: <inboxPrefix>.>`。
